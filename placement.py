"""Supply-side placement and safe node draining on top of ``DemandView``.

``PlacementView`` stores only control state in the same SQLite database used by
``DemandView``: admitted groups, the single in-flight drain and the retired-node
set.  The actual copies live in the caller-supplied node provider, whose
``inventory()`` is the authority for physical capacity and whose ``create_copy``
and ``remove_copy`` are the only writes.  Every control mutation is a short
SQLite transaction, so a different process can continue the work between two
calls, including in the middle of a drain.

A group is an indivisible unit of ``units`` running copies.  Admittance respects
the pool allocations returned by ``DemandView.allocation()``.  A drain is safe
only when a sequence of at most three whole-group moves empties the node; each
move copies to an allowed target, switches the served copy, then removes the old
copy.  The plan is recomputed from the committed control state after every
observable write, so an interrupted copy or cleanup is always finished first.
"""

import json
import sqlite3
import uuid
from contextlib import closing, contextmanager

_LIMIT = 2**63 - 1
_MAX_GROUPS = 8
_MAX_STEPS = 3

_SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS placement_meta (
        key TEXT PRIMARY KEY, value TEXT NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS placement_groups (
        name TEXT PRIMARY KEY,
        pool TEXT NOT NULL,
        units INTEGER NOT NULL CHECK (typeof(units) = 'integer'),
        allowed TEXT NOT NULL,
        node TEXT NOT NULL,
        copy_id TEXT NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS placement_drain (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        node TEXT NOT NULL,
        remaining INTEGER NOT NULL,
        move_group TEXT,
        source_copy TEXT,
        source_node TEXT,
        target_copy TEXT,
        target_node TEXT,
        phase TEXT CHECK (phase IN ('creating', 'cleaning') OR phase IS NULL))''',
    '''CREATE TABLE IF NOT EXISTS placement_retired (
        node TEXT PRIMARY KEY)''',
)

_DRAIN_KEYS = ('node', 'remaining', 'move_group', 'source_copy', 'source_node',
               'target_copy', 'target_node', 'phase')


def _check_int(value, low, high, message):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(message)


def _check_name(value, message):
    if not isinstance(value, str) or not value:
        raise ValueError(message)


def _check_nodes(nodes):
    if not isinstance(nodes, dict):
        raise ValueError('nodes must be a mapping of node names to capacities')
    if not 2 <= len(nodes) <= 5:
        raise ValueError('nodes must contain 2 to 5 entries')
    checked = {}
    for node, capacity in nodes.items():
        _check_name(node, 'node names must be nonempty strings')
        _check_int(capacity, 1, _LIMIT, 'node capacity must be an integer from 1 to 2**63 - 1')
        checked[node] = capacity
    return checked


def _check_allowed(allowed_nodes, nodes):
    try:
        values = set(allowed_nodes)
    except TypeError:
        raise ValueError('allowed_nodes must be a nonempty set of known nodes')
    if not values:
        raise ValueError('allowed_nodes must be a nonempty set of known nodes')
    for node in values:
        if not isinstance(node, str) or not node or node not in nodes:
            raise ValueError('allowed_nodes must be a nonempty set of known nodes')
    return frozenset(values)


class PlacementView:
    """Admit groups and drain nodes using a physical copy provider."""

    def __init__(self, path, nodes, provider):
        """Create the control entry point for a fixed topology.

        The topology is recorded on first use and must match on every reopen.
        The first use starts from an empty node inventory; nothing is assumed to
        be already present in the provider.
        """
        self.path = path
        self.nodes = _check_nodes(nodes)
        if provider is None or not all(
                callable(getattr(provider, name, None))
                for name in ('inventory', 'create_copy', 'remove_copy')):
            raise ValueError('provider must expose inventory(), create_copy() and remove_copy()')
        self.provider = provider
        encoded = json.dumps(self.nodes, sort_keys=True)
        # Short-lived connections plus a busy timeout let a second process take
        # over between calls (and even between two writes of one drain step)
        # instead of failing with "database is locked".
        self.timeout = 30.0
        with self._transaction() as db:
            for statement in _SCHEMA:
                db.execute(statement)
            row = db.execute("SELECT value FROM placement_meta WHERE key = 'nodes'").fetchone()
            if row is None:
                db.execute("INSERT INTO placement_meta VALUES ('nodes', ?)", (encoded,))
            elif row[0] != encoded:
                raise ValueError('topology differs from the one already recorded')

    # -- storage helpers ------------------------------------------------------

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path, timeout=self.timeout)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def _allocation(db):
        """Read approved allocation using ``DemandView``'s public contract."""
        if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'config'"
                      ).fetchone() is None:
            return {}
        if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pools'"
                      ).fetchone() is None:
            return {}
        if db.execute("SELECT 1 FROM config WHERE key = 'capacity'").fetchone() is None:
            return {}
        return {pool: units for pool, units in
                db.execute('SELECT pool, units FROM pools WHERE units != 0')}

    @staticmethod
    def _groups(db):
        groups = {}
        for name, pool, units, allowed, node, copy_id in db.execute(
                'SELECT name, pool, units, allowed, node, copy_id FROM placement_groups'):
            groups[name] = (pool, tuple(json.loads(allowed)), node, units, copy_id)
        return groups

    @staticmethod
    def _drain(db):
        row = db.execute(
            'SELECT ' + ', '.join(_DRAIN_KEYS) + ' FROM placement_drain WHERE id = 1').fetchone()
        return None if row is None else dict(zip(_DRAIN_KEYS, row))

    @staticmethod
    def _retired(db):
        return {row[0] for row in db.execute('SELECT node FROM placement_retired')}

    # -- public reads ---------------------------------------------------------

    def placements(self):
        """Return ``{group: (pool, node, units, copy_id)}`` for served copies."""
        with closing(sqlite3.connect(self.path)) as db, db:
            return {name: (pool, node, units, copy_id) for name, pool, units, node, copy_id
                    in db.execute('SELECT name, pool, units, node, copy_id FROM placement_groups')}

    # -- physical inventory ---------------------------------------------------

    def _inventory(self):
        return {copy_id: tuple(record) for copy_id, record in self.provider.inventory().items()}

    @staticmethod
    def _tentative(inventory, drain, groups):
        """Real inventory plus a target copy whose creation is still pending."""
        state = dict(inventory)
        if (drain and drain['phase'] == 'creating'
                and drain['target_copy'] not in state and drain['move_group'] in groups):
            target = drain['target_node']
            units = groups[drain['move_group']][3]
            state[drain['target_copy']] = (drain['move_group'], target, units,
                                           drain['source_copy'])
        return state

    @staticmethod
    def _usage(inventory):
        usage = {}
        for _, node, units, _ in inventory.values():
            usage[node] = usage.get(node, 0) + units
        return usage

    def _next_copy_id(self):
        return 'copy-' + uuid.uuid4().hex

    # -- planner --------------------------------------------------------------

    def _solve(self, groups, inventory, drain, remaining, retired, immovable=frozenset()):
        """Return the first feasible move sequence emptying the drain node.

        The first element is either the fixed continuation of an already
        started physical copy (whose creation budget was already spent) or the
        lexicographically first new ``(group, target)`` move.  ``None`` means
        the drain cannot be finished within ``remaining`` new moves.  Groups in
        ``immovable`` (a freshly admitted group) must stay where they are.

        A drain node counts as emptied only when no group remains there and no
        real copy is still stored there.  Tracking both matters in the middle of
        a move: the service switch has already happened but the old copy's
        removal is still pending.
        """
        source = drain['node']
        inv = dict(inventory)
        grp = dict(groups)
        steps = []
        if drain['phase']:
            name = drain['move_group']
            target = drain['target_node']
            target_copy = drain['target_copy']
            source_copy = drain['source_copy']
            units = grp[name][3]
            if target_copy not in inv:
                inv[target_copy] = (name, target, units, source_copy)
            grp[name] = (grp[name][0], grp[name][1], target, units, target_copy)
            # The old served copy is cleaned up after the switch and before any
            # following move; cleanup never spends a migration.
            inv.pop(source_copy, None)
            steps.append((name, target))

        def empty(state, current):
            return (not any(record[1] == source for record in state.values())
                    and not any(record[2] == source for record in current.values()))

        def search(current, state, budget, prefix):
            if empty(state, current):
                return list(prefix)
            if budget == 0:
                return None
            usage = self._usage(state)
            candidates = []
            for name in sorted(current):
                if name in immovable:
                    continue
                pool, allowed, node, units, copy_id = current[name]
                for target in sorted(allowed):
                    if target == node or target == source or target in retired:
                        continue
                    if usage.get(target, 0) + units > self.nodes[target]:
                        continue
                    candidates.append((name, target))
            for name, target in candidates:
                pool, allowed, node, units, copy_id = current[name]
                next_groups = dict(current)
                next_inv = dict(state)
                next_inv.pop(copy_id, None)
                planned = ('planned', name, target, budget)
                next_inv[planned] = (name, target, units, None)
                next_groups[name] = (pool, allowed, target, units, planned)
                found = search(next_groups, next_inv, budget - 1, prefix + [(name, target)])
                if found is not None:
                    return found
            return None

        return search(grp, inv, remaining, steps)

    def _feasible_with(self, groups, inventory, drain, retired, extra, remaining):
        """Check the drain still finishes if ``extra`` is added to the inventory.

        The newly admitted group is treated as fixed: admission chooses where it
        goes, it never plans to move the new group afterwards.
        """
        trial_groups = dict(groups)
        trial_inv = dict(inventory)
        if extra is not None:
            name, pool, allowed, node, units, copy_id = extra
            trial_groups[name] = (pool, allowed, node, units, copy_id)
            trial_inv[copy_id] = (name, node, units, None)
        return self._solve(trial_groups, trial_inv, drain, remaining, retired,
                           immovable=frozenset(extra[:1])) is not None

    # -- admission ------------------------------------------------------------

    def admit(self, group, pool, units, allowed_nodes):
        """Admit one indivisible group, returning ``placed``/``quota``/``no_placement``."""
        _check_name(group, 'group must be a nonempty string')
        _check_name(pool, 'pool must be a nonempty string')
        _check_int(units, 1, _LIMIT, 'units must be an integer from 1 to 2**63 - 1')
        allowed = _check_allowed(allowed_nodes, self.nodes)

        with self._transaction() as db:
            groups = self._groups(db)
            drain = self._drain(db)
            retired = self._retired(db)
            if group in groups:
                old_pool, old_allowed, _, old_units, _ = groups[group]
                if (old_pool, old_units, frozenset(old_allowed)) != (pool, units, allowed):
                    raise ValueError('group already admitted with different parameters')
                return 'placed'
            if len(groups) >= _MAX_GROUPS:
                raise ValueError('at most %d admitted groups are allowed' % _MAX_GROUPS)
            used = {}
            for group_pool, _, _, group_units, _ in groups.values():
                used[group_pool] = used.get(group_pool, 0) + group_units
            allocation = self._allocation(db)
            if units > allocation.get(pool, 0) - used.get(pool, 0):
                return 'quota'

            inventory = self._inventory()
            physical = self._tentative(inventory, drain, groups)
            usage = self._usage(physical)
            source = drain['node'] if drain else None
            chosen = None
            for node in sorted(allowed):
                if node in retired or node == source:
                    continue
                if usage.get(node, 0) + units > self.nodes[node]:
                    continue
                copy_id = self._next_copy_id()
                if drain is not None:
                    extra = (group, pool, allowed, node, units, copy_id)
                    if not self._feasible_with(groups, physical, drain, retired,
                                               extra, drain['remaining']):
                        continue
                chosen = (node, copy_id)
                break
            if chosen is None:
                return 'no_placement'

            node, copy_id = chosen
            # The physical copy is created before the placement row commits, so
            # ``placements()`` never names a copy that does not exist.  Control
            # calls are serial, so holding the write transaction across the
            # provider call cannot contend with another controller.
            self.provider.create_copy(copy_id, group, node, units, None)
            db.execute('INSERT INTO placement_groups VALUES (?, ?, ?, ?, ?, ?)',
                       (group, pool, units, json.dumps(list(allowed)), node, copy_id))
        return 'placed'

    # -- draining -------------------------------------------------------------

    def begin_drain(self, node):
        """Start draining one node, returning ``started``/``busy``/``infeasible``."""
        _check_name(node, 'node must be a nonempty string')
        if node not in self.nodes:
            raise ValueError('unknown node')
        with self._transaction() as db:
            if node in self._retired(db):
                raise ValueError('node is already decommissioned')
            if self._drain(db) is not None:
                return 'busy'
            groups = self._groups(db)
            retired = self._retired(db)
            inventory = self._tentative(self._inventory(), None, groups)
            hypothetical = {'node': node, 'phase': None, 'remaining': _MAX_STEPS}
            if self._solve(groups, inventory, hypothetical, _MAX_STEPS, retired) is None:
                return 'infeasible'
            db.execute('INSERT INTO placement_drain (id, node, remaining) VALUES (1, ?, ?)',
                       (node, _MAX_STEPS))
        return 'started'

    def _switch(self, group, target_copy, target_node):
        with self._transaction() as db:
            db.execute('UPDATE placement_groups SET node = ?, copy_id = ? WHERE name = ?',
                       (target_node, target_copy, group))
            db.execute("UPDATE placement_drain SET phase = 'cleaning' WHERE id = 1")

    def _start_move(self, group, target, source_copy, source_node, target_copy):
        with self._transaction() as db:
            db.execute('UPDATE placement_drain SET remaining = remaining - 1, '
                       'move_group = ?, source_copy = ?, source_node = ?, '
                       "target_copy = ?, target_node = ?, phase = 'creating' WHERE id = 1",
                       (group, source_copy, source_node, target_copy, target))

    @staticmethod
    def _clear_move(db):
        db.execute("UPDATE placement_drain SET phase = NULL, move_group = NULL, "
                   'source_copy = NULL, source_node = NULL, target_copy = NULL, '
                   'target_node = NULL WHERE id = 1')

    def _finish(self):
        """Retire the drain node when its physical inventory is empty."""
        with self._transaction() as db:
            drain = self._drain(db)
            if drain is None:
                return 'idle'
            self._clear_move(db)
            node = drain['node']
        inventory = self._inventory()
        if any(record[1] == node for record in inventory.values()):
            return 'progress'
        with self._transaction() as db:
            drain = self._drain(db)
            if drain is None:
                return 'drained'
            node = drain['node']
            inventory = self._inventory()
            if any(record[1] == node for record in inventory.values()):
                return 'progress'
            db.execute('INSERT OR IGNORE INTO placement_retired VALUES (?)', (node,))
            db.execute('DELETE FROM placement_drain WHERE id = 1')
            return 'drained'

    def _units(self, group):
        with closing(sqlite3.connect(self.path)) as db, db:
            row = db.execute('SELECT units FROM placement_groups WHERE name = ?',
                             (group,)).fetchone()
            return row[0] if row else None

    def advance_drain(self):
        """Perform at most one group migration, returning progress/retry/idle/drained."""
        with closing(sqlite3.connect(self.path)) as db, db:
            drain = self._drain(db)
        if drain is None:
            return 'idle'

        node = drain['node']
        target_copy = drain['target_copy']
        source_copy = drain['source_copy']
        target_node = drain['target_node']

        if drain['phase'] == 'creating':
            name = drain['move_group']
            inventory = self._inventory()
            if target_copy not in inventory:
                units = self._units(name)
                try:
                    self.provider.create_copy(target_copy, name, target_node,
                                              units, source_copy)
                except TimeoutError:
                    # Stop here whether or not the copy landed: the pending
                    # state is reused on the next call, and nothing else is
                    # written this time.
                    return 'retry'
            self._switch(name, target_copy, target_node)
            drain = dict(drain, phase='cleaning')

        if drain['phase'] == 'cleaning':
            name = drain['move_group']
            source_copy = drain['source_copy']
            inventory = self._inventory()
            if source_copy in inventory:
                try:
                    self.provider.remove_copy(source_copy)
                except TimeoutError:
                    return 'retry'
            return self._finish()

        # No physical work in flight: pick the first move of a feasible plan.
        with closing(sqlite3.connect(self.path)) as db, db:
            groups = self._groups(db)
            retired = self._retired(db)
        inventory = self._tentative(self._inventory(), drain, groups)
        plan = self._solve(groups, inventory, drain, drain['remaining'], retired)
        if plan is None:
            return 'retry'
        if not plan:
            return self._finish()

        group, target = plan[0]
        pool, allowed, source_node, units, served_copy = groups[group]
        new_copy = self._next_copy_id()
        self._start_move(group, target, served_copy, source_node, new_copy)
        try:
            self.provider.create_copy(new_copy, group, target, units, served_copy)
        except TimeoutError:
            return 'retry'
        self._switch(group, new_copy, target)
        try:
            self.provider.remove_copy(served_copy)
        except TimeoutError:
            return 'retry'
        return self._finish()

"""Persistent incremental service demand and provisioning eligibility.

Worker facts (``workers``) always hold the raw pool reported by the worker.
The active totals (``totals``) are the effective view consumed by ``eligible``.
A pool renaming rule set can be published online: a pending rule set is
backfilled incrementally into ``pending_totals`` and atomically swapped in by
``publish_rules``.  The backfill walks the raw facts in worker-ID order behind
a persisted cursor, so a call never has to rescan the whole population and
``apply`` only touches the workers a batch mentions.

Updates committed while a rule set is pending are reflected in the pending
view in the same transaction: a worker at or below the cursor has already been
folded into the pending view, so its old contribution is replaced there; a
worker above the cursor is picked up later by the backfill with its newest
fact.  Either way the pending view follows the worker's latest raw fact.
"""

import json
import sqlite3
import uuid
from contextlib import closing, contextmanager

_SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS workers (
        worker TEXT PRIMARY KEY, pool TEXT NOT NULL, units INTEGER NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS totals (
        pool TEXT PRIMARY KEY, units INTEGER NOT NULL
        CHECK (typeof(units) = 'integer' AND units >= 0))''',
    '''CREATE TABLE IF NOT EXISTS config (
        key TEXT PRIMARY KEY, value INTEGER NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS pending_rules (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        mapping TEXT NOT NULL,
        cursor_worker TEXT)''',
    # The rules currently used to build ``totals`` from raw worker facts.
    '''CREATE TABLE IF NOT EXISTS active_rules (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        mapping TEXT NOT NULL)''',
    # Pending totals use TEXT so a pool can temporarily exceed 2**63 - 1 while
    # the active view keeps accepting legal writes.  Publication checks them.
    '''CREATE TABLE IF NOT EXISTS pending_totals (
        pool TEXT PRIMARY KEY, units TEXT NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS pools (
        pool TEXT PRIMARY KEY, units INTEGER NOT NULL
        CHECK (typeof(units) = 'integer' AND units >= 0))''',
    '''CREATE TABLE IF NOT EXISTS plans (
        token TEXT PRIMARY KEY,
        pool TEXT NOT NULL,
        units INTEGER NOT NULL,
        demand INTEGER NOT NULL,
        allocated INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('open', 'spent')))''',
)

_LIMIT = 2**63 - 1


def _check_int(value, low, high, message):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(message)


def _check_pool(pool, message='pool must be a nonempty string'):
    if not isinstance(pool, str) or not pool:
        raise ValueError(message)


def _check_rules(rules):
    if not isinstance(rules, dict):
        raise ValueError('rules must be a mapping of pool names')
    if len(rules) > 128:
        raise ValueError('at most 128 mappings per rule set')
    checked = {}
    for source, effective in rules.items():
        _check_pool(source, 'pool names must be nonempty strings')
        _check_pool(effective, 'pool names must be nonempty strings')
        checked[source] = effective
    return checked


class DemandView:
    def __init__(self, path):
        self.path = path
        with self._transaction() as db:
            for statement in _SCHEMA:
                db.execute(statement)

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def _adjust(db, pool, delta):
        db.execute('INSERT OR IGNORE INTO totals VALUES (?, 0)', (pool,))
        db.execute('UPDATE totals SET units = units + ? WHERE pool = ?', (delta, pool))
        db.execute('DELETE FROM totals WHERE pool = ? AND units = 0', (pool,))

    @staticmethod
    def _effective(pool, rules):
        return rules.get(pool, pool)

    @classmethod
    def _pending_adjust(cls, db, pool, delta):
        """Adjust the pending view with Python integers, outside SQLite range."""
        row = db.execute('SELECT units FROM pending_totals WHERE pool = ?', (pool,)).fetchone()
        units = (int(row[0]) if row else 0) + delta
        if units:
            db.execute('INSERT OR REPLACE INTO pending_totals VALUES (?, ?)', (pool, str(units)))
        else:
            db.execute('DELETE FROM pending_totals WHERE pool = ?', (pool,))

    def apply(self, updates):
        """Commit a mapping of worker -> (pool, demand) or None to withdraw."""
        with self._transaction() as db:
            deltas = {}
            active = db.execute('SELECT mapping FROM active_rules').fetchone()
            active = json.loads(active[0]) if active else {}
            pending = db.execute('SELECT mapping, cursor_worker FROM pending_rules').fetchone()
            if pending:
                pending_mapping = json.loads(pending[0])
                cursor = pending[1]
            else:
                pending_mapping = cursor = None
            for worker, demand in updates.items():
                if not isinstance(worker, str) or not worker:
                    raise ValueError('worker must be a nonempty string')
                before = db.execute('SELECT pool, units FROM workers WHERE worker = ?', (worker,)).fetchone()
                if before:
                    deltas[before[0]] = deltas.get(before[0], 0) - before[1]
                if demand is None:
                    db.execute('DELETE FROM workers WHERE worker = ?', (worker,))
                else:
                    pool, units = demand
                    _check_pool(pool, 'pool and positive integer demand required')
                    if type(units) is not int or not 0 < units < 2**63:
                        raise ValueError('pool and positive integer demand required')
                    db.execute('REPLACE INTO workers VALUES (?, ?, ?)', (worker, pool, units))
                    deltas[pool] = deltas.get(pool, 0) + units
                if pending_mapping is None:
                    continue
                # Workers past the cursor have not been folded into the pending
                # view yet; the backfill will read their newest fact.  Workers
                # at or before it (including new ids below it) are updated here.
                if cursor is not None and worker <= cursor:
                    if before:
                        self._pending_adjust(db, self._effective(before[0], pending_mapping), -before[1])
                    if demand is not None:
                        self._pending_adjust(db, self._effective(demand[0], pending_mapping), demand[1])
            # The active view is derived through the active mapping, not the
            # raw names, once a rule set has been published.
            active_deltas = {}
            for pool, delta in deltas.items():
                effective = self._effective(pool, active)
                active_deltas[effective] = active_deltas.get(effective, 0) + delta
            # Overflow is judged on the batch net result per effective pool.
            for pool, delta in active_deltas.items():
                if not -(2**63) <= delta < 2**63:
                    raise OverflowError('pool demand delta exceeds SQLite integer range')
            for pool, delta in active_deltas.items():
                if delta:
                    self._adjust(db, pool, delta)

    def eligible(self, minimum):
        """Read the committed provisioning candidates in stable pool order."""
        if type(minimum) is not int or not 0 < minimum < 2**63:
            raise ValueError('minimum must be a positive SQLite integer')
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute('SELECT pool, units FROM totals WHERE units >= ? ORDER BY pool', (minimum,)))

    # -- online rule migration ------------------------------------------------

    def begin_rules(self, rules):
        """Start one pending mapping of raw pool names to effective pool names."""
        mapping = _check_rules(rules)
        encoded = json.dumps(mapping, sort_keys=True)
        with self._transaction() as db:
            if db.execute('SELECT 1 FROM pending_rules').fetchone():
                raise ValueError('a rule set is already pending')
            # Starting is cheap: the pending view is built by backfill, which
            # reads the raw facts in worker-ID order from the persisted cursor.
            db.execute('INSERT INTO pending_rules (id, mapping, cursor_worker) VALUES (1, ?, NULL)', (encoded,))

    def backfill(self, limit):
        """Process up to ``limit`` raw worker facts into the pending view."""
        _check_int(limit, 1, 128, 'limit must be an integer from 1 to 128')
        with self._transaction() as db:
            row = db.execute('SELECT mapping, cursor_worker FROM pending_rules').fetchone()
            if row is None:
                raise ValueError('no pending rule set')
            mapping = json.loads(row[0])
            cursor = row[1]
            if cursor is None:
                facts = db.execute('SELECT worker, pool, units FROM workers ORDER BY worker LIMIT ?',
                                   (limit,)).fetchall()
            else:
                facts = db.execute('SELECT worker, pool, units FROM workers WHERE worker > ? '
                                   'ORDER BY worker LIMIT ?', (cursor, limit)).fetchall()
            for worker, pool, units in facts:
                self._pending_adjust(db, self._effective(pool, mapping), units)
            if facts:
                last = facts[-1][0]
                db.execute('UPDATE pending_rules SET cursor_worker = ? WHERE id = 1', (last,))
            else:
                last = cursor
            if last is None:
                remaining = db.execute('SELECT 1 FROM workers LIMIT 1').fetchone()
            else:
                remaining = db.execute('SELECT 1 FROM workers WHERE worker > ? LIMIT 1', (last,)).fetchone()
            return {'processed': len(facts), 'ready': remaining is None}

    def publish_rules(self):
        """Publish the fully backfilled rule set; failures keep the active one."""
        with self._transaction() as db:
            if db.execute('SELECT 1 FROM pending_rules').fetchone() is None:
                raise ValueError('no pending rule set')
            cursor = db.execute('SELECT cursor_worker FROM pending_rules').fetchone()[0]
            if cursor is None:
                remaining = db.execute('SELECT 1 FROM workers LIMIT 1').fetchone()
            else:
                remaining = db.execute('SELECT 1 FROM workers WHERE worker > ? LIMIT 1', (cursor,)).fetchone()
            if remaining:
                return 'not_ready'
            final = []
            for pool, encoded in db.execute('SELECT pool, units FROM pending_totals'):
                units = int(encoded)
                if not 0 <= units <= _LIMIT:
                    return 'overflow'
                if units:
                    final.append((pool, units))
            final.sort()
            db.execute('DELETE FROM totals')
            db.executemany('INSERT INTO totals VALUES (?, ?)', final)
            db.execute('DELETE FROM active_rules')
            db.execute('INSERT INTO active_rules VALUES (1, ?)',
                       (db.execute('SELECT mapping FROM pending_rules').fetchone()[0],))
            # Rule publication never releases or moves allocated units: a pool
            # that lost its demand keeps them until the supply side submits a
            # shrink plan, and untouched pools keep applicable plans.
            db.execute('DELETE FROM pending_totals')
            db.execute('DELETE FROM pending_rules')
            return 'published'

    # -- fixed shared capacity and provisioning plans -------------------------

    def configure_capacity(self, limit):
        """Configure the fixed, shared allocation capacity once."""
        _check_int(limit, 0, _LIMIT, 'capacity must be an integer from 0 to 2**63 - 1')
        with self._transaction() as db:
            row = db.execute('SELECT value FROM config WHERE key = ?', ('capacity',)).fetchone()
            if row is None:
                db.execute('INSERT INTO config VALUES (?, ?)', ('capacity', limit))
            elif row[0] != limit:
                raise ValueError('capacity is already configured with a different value')

    @staticmethod
    def _capacity(db):
        row = db.execute('SELECT value FROM config WHERE key = ?', ('capacity',)).fetchone()
        if row is None:
            raise ValueError('capacity is not configured')
        return row[0]

    def allocation(self):
        """Return allocated units per pool, sorted and without zero entries."""
        with closing(sqlite3.connect(self.path)) as db, db:
            if db.execute('SELECT 1 FROM config WHERE key = ?', ('capacity',)).fetchone() is None:
                return ()
            return tuple(db.execute('SELECT pool, units FROM pools WHERE units != 0 ORDER BY pool'))

    def plan(self, pool):
        """Take a retryable identifier for one pool's provisioning target."""
        _check_pool(pool)
        with self._transaction() as db:
            self._capacity(db)
            demand = db.execute('SELECT units FROM totals WHERE pool = ?', (pool,)).fetchone()
            demand = demand[0] if demand else 0
            allocated = db.execute('SELECT units FROM pools WHERE pool = ?', (pool,)).fetchone()
            allocated = allocated[0] if allocated else 0
            token = uuid.uuid4().hex
            db.execute('INSERT INTO plans VALUES (?, ?, ?, ?, ?, ?)',
                       (token, pool, demand - allocated, demand, allocated, 'open'))
            return token

    def commit_plan(self, token):
        """Commit a plan once, returning replayed, stale, capacity or applied."""
        with self._transaction() as db:
            plan = db.execute(
                'SELECT pool, units, demand, allocated, state FROM plans WHERE token = ?', (token,)).fetchone()
            if plan is None:
                raise ValueError('unknown plan')
            pool, delta, demand, allocated, state = plan
            if state == 'spent':
                return 'replayed'
            capacity = self._capacity(db)
            current_demand = db.execute('SELECT units FROM totals WHERE pool = ?', (pool,)).fetchone()
            current_demand = current_demand[0] if current_demand else 0
            current_allocated = db.execute('SELECT units FROM pools WHERE pool = ?', (pool,)).fetchone()
            current_allocated = current_allocated[0] if current_allocated else 0
            if (current_demand, current_allocated) != (demand, allocated):
                return 'stale'
            total = db.execute('SELECT COALESCE(SUM(units), 0) FROM pools').fetchone()[0]
            if total + delta > capacity:
                return 'capacity'
            db.execute('INSERT OR IGNORE INTO pools VALUES (?, 0)', (pool,))
            db.execute('UPDATE pools SET units = units + ? WHERE pool = ?', (delta, pool))
            db.execute('DELETE FROM pools WHERE pool = ? AND units = 0', (pool,))
            db.execute("UPDATE plans SET state = 'spent' WHERE token = ?", (token,))
            return 'applied'

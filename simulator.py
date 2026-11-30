"""In-memory node simulator: real copies, real capacity, injectable timeouts.

The simulator is a plain object.  ``PlacementView`` only knows the three
provider methods (``inventory``, ``create_copy``, ``remove_copy``), so an
independent simulator with the same interface can reproduce every scenario in
the acceptance tests.

Fault injection is one-shot: set :meth:`fail_create` or :meth:`fail_remove` and
the next matching call raises ``TimeoutError``.  With ``'before'`` the write has
not happened; with ``'after'`` the write is already visible in ``inventory()``
even though the caller saw a timeout.  Nothing is scheduled for later, so a
caller that reopens and re-reads the inventory sees exactly the landed effect.
"""


class NodeSimulator:
    def __init__(self, nodes):
        self._capacity = dict(nodes)
        self._copies = {}
        self._fail_create = None
        self._fail_remove = None
        self.writes = []

    # -- provider interface ---------------------------------------------------

    def inventory(self):
        return dict(self._copies)

    def create_copy(self, copy_id, group, node, units, source_copy_id=None):
        if self._fail_create == 'before':
            self._fail_create = None
            raise TimeoutError('create timed out before landing')
        if copy_id in self._copies:
            existing = self._copies[copy_id]
            if existing != (group, node, units, source_copy_id):
                raise ValueError('copy %r already exists with different parameters' % copy_id)
            return None
        if node not in self._capacity:
            raise ValueError('unknown node %r' % node)
        used = sum(record[2] for record in self._copies.values() if record[1] == node)
        if used + units > self._capacity[node]:
            raise ValueError('node %r is over capacity' % node)
        self._copies[copy_id] = (group, node, units, source_copy_id)
        self.writes.append(('create', copy_id, self._copies[copy_id]))
        if self._fail_create == 'after':
            self._fail_create = None
            raise TimeoutError('create landed but confirmation was lost')
        return None

    def remove_copy(self, copy_id):
        if self._fail_remove == 'before':
            self._fail_remove = None
            raise TimeoutError('remove timed out before landing')
        if copy_id not in self._copies:
            return None
        del self._copies[copy_id]
        self.writes.append(('remove', copy_id, None))
        if self._fail_remove == 'after':
            self._fail_remove = None
            raise TimeoutError('remove landed but confirmation was lost')
        return None

    # -- test controls --------------------------------------------------------

    def fail_create(self, mode='before'):
        """Make the next ``create_copy`` raise; ``after`` lands it first."""
        self._fail_create = mode

    def fail_remove(self, mode='before'):
        """Make the next ``remove_copy`` raise; ``after`` lands it first."""
        self._fail_remove = mode

    def usage(self):
        return {node: sum(r[2] for r in self._copies.values() if r[1] == node)
                for node in self._capacity}

    def copies_on(self, node):
        return {copy_id: record for copy_id, record in self._copies.items()
                if record[1] == node}

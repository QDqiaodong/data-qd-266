"""Persistent incremental service demand and provisioning eligibility."""

import sqlite3
from contextlib import closing, contextmanager


class DemandView:
    def __init__(self, path):
        self.path = path
        with self._transaction() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS workers (
                worker TEXT PRIMARY KEY, pool TEXT NOT NULL, units INTEGER NOT NULL)''')
            db.execute('''CREATE TABLE IF NOT EXISTS totals (
                pool TEXT PRIMARY KEY, units INTEGER NOT NULL
                CHECK (typeof(units) = 'integer' AND units >= 0))''')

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

    def apply(self, updates):
        """Commit a mapping of worker -> (pool, demand) or None to withdraw."""
        with self._transaction() as db:
            deltas = {}
            for worker, demand in updates.items():
                if not isinstance(worker, str) or not worker:
                    raise ValueError('worker must be a nonempty string')
                before = db.execute('SELECT pool, units FROM workers WHERE worker = ?', (worker,)).fetchone()
                if before:
                    deltas[before[0]] = deltas.get(before[0], 0) - before[1]
                if demand is None:
                    db.execute('DELETE FROM workers WHERE worker = ?', (worker,))
                    continue
                pool, units = demand
                if not isinstance(pool, str) or not pool or type(units) is not int or not 0 < units < 2**63:
                    raise ValueError('pool and positive integer demand required')
                db.execute('REPLACE INTO workers VALUES (?, ?, ?)', (worker, pool, units))
                deltas[pool] = deltas.get(pool, 0) + units
            for pool, delta in deltas.items():
                if not -(2**63) <= delta < 2**63:
                    raise OverflowError('pool demand delta exceeds SQLite integer range')
                if delta:
                    self._adjust(db, pool, delta)

    def eligible(self, minimum):
        """Read the committed provisioning candidates in stable pool order."""
        if type(minimum) is not int or not 0 < minimum < 2**63:
            raise ValueError('minimum must be a positive SQLite integer')
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute('SELECT pool, units FROM totals WHERE units >= ? ORDER BY pool', (minimum,)))

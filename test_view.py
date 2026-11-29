import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from view import DemandView


class ViewTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'view.sqlite'
        self.view = DemandView(self.path)

    def test_transfer_changes_provisioning_and_survives_reopen(self):
        self.view.apply({'w1': ('batch', 4), 'w2': ('batch', 3), 'w3': ('live', 2)})
        self.assertEqual(self.view.eligible(5), (('batch', 7),))
        self.view.apply({'w1': ('live', 4), 'w2': None})
        reopened = DemandView(self.path)
        self.assertEqual(reopened.eligible(5), (('live', 6),))
        self.assertEqual(reopened.eligible(1), (('live', 6),))

    def test_failure_rolls_back_facts_and_totals(self):
        self.view.apply({'w': ('live', 3), 'big': ('batch', 2**63 - 1)})
        with self.assertRaises(sqlite3.IntegrityError):
            self.view.apply({'w': ('batch', 2)})
        self.assertEqual(self.view.eligible(1), (('batch', 2**63 - 1), ('live', 3)))
        self.view.apply({'w': None})
        self.assertEqual(self.view.eligible(1), (('batch', 2**63 - 1),))

    def test_uses_net_change_for_a_batch_replacement_at_integer_limit(self):
        self.view.apply({'old': ('live', 2**63 - 1)})
        self.view.apply({'new': ('live', 2**63 - 1), 'old': None})
        self.assertEqual(self.view.eligible(1), (('live', 2**63 - 1),))


class OnlineMigrationTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'view.sqlite'
        self.view = DemandView(self.path)

    def reopen(self):
        return DemandView(self.path)

    def drain(self, view, limit=128):
        steps = []
        while True:
            result = view.backfill(limit)
            steps.append(result)
            if result['ready']:
                return steps

    def test_incremental_backfill_with_concurrent_writes_and_reopen(self):
        view = self.view
        view.apply({'w-back-a': ('back', 2), 'w-back-b': ('back', 2),
                    'w-old': ('old', 7), 'w-stable': ('stable', 2)})
        view.begin_rules({'back': 'live', 'old': 'live'})
        self.assertEqual(view.backfill(1), {'processed': 1, 'ready': False})
        self.assertEqual(view.publish_rules(), 'not_ready')

        # w-back-a was already processed; the old view keeps serving.
        view.apply({'w-back-a': ('live', 3)})
        view.apply({'w-back-0': ('back', 3)})
        view.apply({'w-back-b': None})
        self.assertEqual(view.eligible(1), (('back', 3), ('live', 3), ('old', 7), ('stable', 2)))

        # A rejected active batch leaves no contribution in either view.
        with self.assertRaises(ValueError):
            view.apply({'w-old': ('old', 1), 'w-stable': ('stable', 0)})

        view = self.reopen()
        self.assertEqual(view.eligible(1), (('back', 3), ('live', 3), ('old', 7), ('stable', 2)))
        self.assertEqual(view.backfill(1), {'processed': 1, 'ready': False})
        self.assertEqual(view.publish_rules(), 'not_ready')
        steps = self.drain(view, limit=1)
        self.assertTrue(steps[-1]['ready'])
        self.assertTrue(all(step['processed'] == 1 for step in steps))

        self.assertEqual(view.publish_rules(), 'published')
        self.assertEqual(view.eligible(1), (('live', 13), ('stable', 2)))

        # A new mapping is derived from the raw facts, not from the old view.
        view.begin_rules({})
        self.drain(view)
        self.assertEqual(view.publish_rules(), 'published')
        self.assertEqual(view.eligible(1), (('back', 3), ('live', 3), ('old', 7), ('stable', 2)))

    def test_backfill_batches_are_bounded_and_never_prematurely_ready(self):
        self.view.apply({f'w{i:02d}': ('back', 1) for i in range(10)})
        self.view.begin_rules({'back': 'live'})
        total = 0
        while True:
            result = self.view.backfill(3)
            self.assertLessEqual(result['processed'], 3)
            total += result['processed']
            if result['ready']:
                break
            self.assertGreaterEqual(result['processed'], 1)
        self.assertEqual(total, 10)
        self.assertEqual(self.view.publish_rules(), 'published')
        self.assertEqual(self.view.eligible(1), (('live', 10),))

    def test_argument_validation(self):
        for limit in (0, 129, True, 1.0, '1'):
            with self.assertRaises(ValueError):
                self.view.backfill(limit)
        with self.assertRaises(ValueError):
            self.view.backfill(1)
        with self.assertRaises(ValueError):
            self.view.publish_rules()
        self.view.begin_rules({})
        with self.assertRaises(ValueError):
            self.view.begin_rules({})
        self.view.apply({})
        with self.assertRaises(ValueError):
            self.view.begin_rules({'': 'x'})
        with self.assertRaises(ValueError):
            self.view.begin_rules({str(i): 'x' for i in range(129)})

    def test_plan_lifecycle_and_capacity(self):
        view = self.view
        view.apply({'w-old': ('old', 6), 'w-stable': ('stable', 2)})
        self.assertEqual(view.allocation(), ())
        with self.assertRaises(ValueError):
            view.plan('old')
        with self.assertRaises(ValueError):
            view.configure_capacity(True)
        view.configure_capacity(15)
        view.configure_capacity(15)
        with self.assertRaises(ValueError):
            view.configure_capacity(14)

        token = view.plan('old')
        self.assertEqual(view.commit_plan(token), 'applied')
        self.assertEqual(view.commit_plan(token), 'replayed')
        self.assertEqual(view.allocation(), (('old', 6),))
        with self.assertRaises(ValueError):
            view.commit_plan('unknown')
        with self.assertRaises(ValueError):
            view.plan('')

    def test_rule_switch_and_plans_across_reopen(self):
        view = self.view
        view.configure_capacity(15)
        view.apply({'w-back': ('back', 6), 'w-old': ('old', 6), 'w-stable': ('stable', 2)})
        self.assertEqual(view.commit_plan(view.plan('old')), 'applied')

        # Old demand rises to 7; take an expand plan and an unexecuted stable plan.
        view.apply({'w-old': ('old', 7)})
        old_plan = view.plan('old')
        stable_plan = view.plan('stable')

        view.begin_rules({'back': 'live', 'old': 'live'})
        self.drain(view)
        self.assertEqual(view.publish_rules(), 'published')

        view = self.reopen()
        self.assertEqual(view.commit_plan(old_plan), 'stale')
        self.assertEqual(view.commit_plan(stable_plan), 'applied')
        self.assertEqual(view.allocation(), (('old', 6), ('stable', 2)))
        self.assertEqual(view.eligible(1), (('live', 13), ('stable', 2)))

        # Live needs 13 while old still holds 6; release it with a shrink plan.
        live_plan = view.plan('live')
        self.assertEqual(view.commit_plan(live_plan), 'capacity')
        self.assertEqual(view.commit_plan(view.plan('old')), 'applied')
        view = self.reopen()
        self.assertEqual(view.commit_plan(live_plan), 'applied')
        view = self.reopen()
        self.assertEqual(view.commit_plan(live_plan), 'replayed')
        self.assertEqual(view.allocation(), (('live', 13), ('stable', 2)))

    def test_overflow_blocks_publish_but_not_active_writes(self):
        view = self.view
        view.apply({'x': ('p0', 2**63 - 1), 'y': ('p1', 1)})
        view.begin_rules({'p0': 'z', 'p1': 'z'})
        self.assertEqual(self.drain(view)[-1], {'processed': 2, 'ready': True})
        self.assertEqual(view.publish_rules(), 'overflow')
        self.assertEqual(view.eligible(1), (('p0', 2**63 - 1), ('p1', 1)))

        # Active writes stay legal and readable while the pending view is over.
        view.apply({'y': ('q', 1)})
        self.assertEqual(view.eligible(1), (('p0', 2**63 - 1), ('q', 1)))

        view = self.reopen()
        self.assertEqual(view.backfill(128), {'processed': 0, 'ready': True})
        self.assertEqual(view.publish_rules(), 'published')
        self.assertEqual(view.eligible(1), (('q', 1), ('z', 2**63 - 1)))

        # Net-zero replacement at the integer limit keeps atomic semantics.
        view.apply({'a': ('live', 2**63 - 1)})
        view.apply({'b': ('live', 2**63 - 1), 'a': None})
        self.assertEqual(view.eligible(1), (('live', 2**63 - 1), ('q', 1), ('z', 2**63 - 1)))
        with self.assertRaises(sqlite3.IntegrityError):
            view.apply({'c': ('live', 1)})
        self.assertEqual(view.eligible(1), (('live', 2**63 - 1), ('q', 1), ('z', 2**63 - 1)))

    def test_write_above_cursor_is_read_by_backfill_with_latest_fact(self):
        view = self.view
        view.apply({'a': ('back', 1), 'z': ('back', 1)})
        view.begin_rules({'back': 'live'})
        self.assertEqual(view.backfill(1), {'processed': 1, 'ready': False})
        # 'z' is still past the cursor; its newest fact is what backfill reads.
        view.apply({'z': ('old', 5)})
        self.assertEqual(view.backfill(128), {'processed': 1, 'ready': True})
        self.assertEqual(view.publish_rules(), 'published')
        self.assertEqual(view.eligible(1), (('live', 1), ('old', 5)))

    def test_new_worker_past_cursor_delays_publication(self):
        view = self.view
        view.apply({'a': ('back', 1)})
        view.begin_rules({'back': 'live'})
        self.drain(view)
        view.apply({'b': ('back', 2)})
        self.assertEqual(view.publish_rules(), 'not_ready')
        self.assertEqual(view.backfill(128), {'processed': 1, 'ready': True})
        self.assertEqual(view.publish_rules(), 'published')
        self.assertEqual(view.eligible(1), (('live', 3),))

    def test_allocation_is_empty_without_capacity_and_drops_zeros(self):
        view = self.view
        view.apply({'w': ('p', 3)})
        self.assertEqual(view.allocation(), ())
        view.configure_capacity(10)
        self.assertEqual(view.commit_plan(view.plan('p')), 'applied')
        self.assertEqual(view.allocation(), (('p', 3),))
        view.apply({'w': ('p', 1)})
        self.assertEqual(view.commit_plan(view.plan('p')), 'applied')
        self.assertEqual(view.allocation(), (('p', 1),))
        view.apply({'w': None})
        self.assertEqual(view.commit_plan(view.plan('p')), 'applied')
        self.assertEqual(view.allocation(), ())

    def test_two_connections_hand_off_backfill_and_reports(self):
        first = self.view
        second = DemandView(self.path)
        first.apply({'a': ('back', 2), 'b': ('old', 4), 'c': ('stable', 2)})
        first.begin_rules({'back': 'live', 'old': 'live'})
        self.assertEqual(first.backfill(1), {'processed': 1, 'ready': False})
        second.apply({'b': ('old', 7)})
        second.apply({'d': ('back', 6)})
        self.assertEqual(second.publish_rules(), 'not_ready')
        self.assertEqual(second.eligible(1), (('back', 8), ('old', 7), ('stable', 2)))
        self.assertEqual(second.backfill(128), {'processed': 3, 'ready': True})
        self.assertEqual(first.publish_rules(), 'published')
        self.assertEqual(DemandView(self.path).eligible(1), (('live', 15), ('stable', 2)))

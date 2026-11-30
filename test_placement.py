import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from placement import PlacementView
from simulator import NodeSimulator
from view import DemandView


class PlacementTestBase(unittest.TestCase):
    NODES = {'a': 5, 'b': 8, 'c': 5}

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'view.sqlite'
        self.demand = DemandView(self.path)
        self.sim = NodeSimulator(self.NODES)
        self.view = PlacementView(self.path, self.NODES, self.sim)
        self._capacity = None

    def set_capacity(self, capacity):
        if self._capacity != capacity:
            if self._capacity is not None:
                self.skipTest('DemandView capacity is fixed per database')
            self.demand.configure_capacity(capacity)
            self._capacity = capacity

    def approve_to(self, pool, demand):
        """Make ``pool`` demand exactly ``demand`` and commit its allocation."""
        self.demand.apply({'w-' + pool: (pool, demand)})
        self.assertEqual(self.demand.commit_plan(self.demand.plan(pool)), 'applied')
        self.assertEqual(dict(self.demand.allocation()).get(pool), demand)

    def approve(self, pool, demand, capacity):
        self.set_capacity(capacity)
        self.approve_to(pool, demand)

    def bump_allocation(self, pool, extra):
        target = dict(self.demand.allocation()).get(pool, 0) + extra
        self.assertLessEqual(target, self._capacity)
        self.approve_to(pool, target)

    def reopen(self):
        return PlacementView(self.path, self.NODES, self.sim)

    def copies_per_group(self):
        counts = {}
        for group, _, _, _ in self.sim.inventory().values():
            counts[group] = counts.get(group, 0) + 1
        return counts

    def served_copies_exist(self, view=None):
        inventory = self.sim.inventory()
        for _, _, units, copy_id in (view or self.view).placements().values():
            record = inventory.get(copy_id)
            self.assertIsNotNone(record, 'served copy %r is missing' % copy_id)
            self.assertEqual(record[2], units)
        return True


class InfeasibleDrainTests(PlacementTestBase):
    NODES = {'a': 5, 'b': 8, 'c': 5}

    def test_infeasible_drain_leaves_everything_and_admission_still_works(self):
        self.approve('A', 4, 14)
        self.approve('B', 5, 14)
        self.approve('C', 4, 14)

        self.assertEqual(self.view.admit('A', 'A', 4, {'a', 'b'}), 'placed')
        self.assertEqual(self.view.admit('B', 'B', 5, {'b', 'c'}), 'placed')
        self.assertEqual(self.view.admit('C', 'C', 4, {'b', 'c'}), 'placed')
        self.assertEqual({name: node for name, (_, node, _, _) in self.view.placements().items()},
                         {'A': 'a', 'B': 'b', 'C': 'c'})

        before_inventory = self.sim.inventory()
        before_writes = list(self.sim.writes)
        self.assertEqual(self.view.begin_drain('a'), 'infeasible')
        self.assertEqual(self.sim.inventory(), before_inventory)
        self.assertEqual(self.sim.writes, before_writes)
        self.assertEqual({name: node for name, (_, node, _, _) in self.view.placements().items()},
                         {'A': 'a', 'B': 'b', 'C': 'c'})

        # The refused drain did not retire the node: a group only allowed on
        # ``a`` can still be admitted once quota is available.
        self.demand.apply({'w-A': ('A', 4)})
        self.assertEqual(self.demand.commit_plan(self.demand.plan('A')), 'applied')
        self.assertEqual(self.view.admit('D', 'A', 1, {'a'}), 'quota')
        self.demand.apply({'w-A': ('A', 5)})
        self.assertEqual(self.demand.commit_plan(self.demand.plan('A')), 'applied')
        self.assertEqual(self.view.admit('D', 'A', 1, {'a'}), 'placed')
        self.assertEqual(self.view.placements()['D'][1], 'a')


class DrainMigrationTests(PlacementTestBase):
    NODES = {'a': 4, 'b': 4, 'c': 2, 'd': 2, 'e': 2}

    def test_admission_picks_the_node_that_keeps_the_drain_feasible(self):
        self.approve('rollout', 8, 8)
        self.assertEqual(self.view.admit('A', 'rollout', 4, {'a', 'b'}), 'placed')
        self.assertEqual(self.view.admit('B', 'rollout', 2, {'b', 'c', 'd', 'e'}), 'placed')
        self.served_copies_exist()
        self.assertEqual(self.view.begin_drain('a'), 'started')

        # Admitting C on b would leave A no room; c is the only safe target.
        self.assertEqual(self.view.admit('C', 'rollout', 1, {'b', 'c'}), 'placed')
        self.assertEqual(self.view.placements()['C'][1], 'c')

        self.assertEqual(self.view.advance_drain(), 'progress')
        self.served_copies_exist()
        # B had to leave b first; c is full, so the first target is d.
        self.assertEqual(self.view.placements()['B'][1], 'd')
        self.assertEqual(self.view.advance_drain(), 'drained')
        self.assertEqual(self.view.placements()['A'][1], 'b')
        self.assertEqual(self.view.advance_drain(), 'idle')

        self.assertEqual(self.sim.copies_on('a'), {})
        self.assertEqual(self.copies_per_group(), {'A': 1, 'B': 1, 'C': 1})


class TimeoutFaultTests(PlacementTestBase):
    NODES = {'a': 4, 'b': 4, 'c': 2, 'd': 2, 'e': 2}

    def test_lost_confirmations_reuse_the_landed_copy(self):
        self.approve('rollout', 8, 9)
        self.assertEqual(self.view.admit('A', 'rollout', 4, {'a', 'b'}), 'placed')
        self.assertEqual(self.view.admit('B', 'rollout', 2, {'b', 'c', 'd', 'e'}), 'placed')
        self.assertEqual(self.view.begin_drain('a'), 'started')
        self.assertEqual(self.view.admit('C', 'rollout', 1, {'b', 'c'}), 'placed')

        # 1. Creation times out before landing: no physical change at all.
        inventory_before = self.sim.inventory()
        self.sim.fail_create('before')
        self.assertEqual(self.view.advance_drain(), 'retry')
        self.assertEqual(self.sim.inventory(), inventory_before)
        self.assertEqual(self.view.placements()['B'][1], 'b')

        # 2. Creation lands but confirmation is lost: the target copy exists,
        # the old copy still serves, and d is physically full.
        self.sim.fail_create('after')
        self.assertEqual(self.view.advance_drain(), 'retry')
        self.served_copies_exist()
        self.assertEqual(self.view.placements()['B'][1], 'b')
        b_copies = [c for c, r in self.sim.inventory().items() if r[0] == 'B']
        self.assertEqual(len(b_copies), 2)
        self.assertEqual(self.sim.usage()['d'], 2)
        self.assertEqual(self.view.admit('D', 'rollout', 1, {'d'}), 'no_placement')

        # 3. Quota is enforced from the existing allocation only: the extra
        # physical B copy does not consume quota.
        self.approve_to('rollout', 7)
        self.assertEqual(self.view.admit('E', 'rollout', 1, {'e'}), 'quota')

        # 4. Restoring quota lets the same request succeed on e.
        self.approve_to('rollout', 8)
        self.assertEqual(self.view.admit('E', 'rollout', 1, {'e'}), 'placed')
        self.assertEqual(self.view.placements()['E'][1], 'e')

        # 5. Reopen and continue; inject a timeout before cleaning B's old copy.
        view = self.reopen()
        target_copy = None
        self.sim.fail_remove('before')
        self.assertEqual(view.advance_drain(), 'retry')
        self.assertEqual(view.placements()['B'][1], 'd')
        b_record = view.placements()['B']
        target_copy = b_record[3]
        self.assertEqual(self.sim.inventory()[target_copy][1], 'd')
        old_b = [c for c, r in self.sim.inventory().items() if r[0] == 'B' and r[1] == 'b']
        self.assertEqual(len(old_b), 1)
        self.assertEqual(sorted(r[1] for r in self.sim.inventory().values() if r[0] == 'B'),
                         ['b', 'd'])

        # 6. Cleanup lands but its confirmation is lost.
        self.sim.fail_remove('after')
        self.assertEqual(view.advance_drain(), 'retry')
        self.assertEqual(sorted(r[1] for r in self.sim.inventory().values() if r[0] == 'B'),
                         ['d'])
        self.assertEqual(view.placements()['B'][3], target_copy)

        # 7. Reopen again: B keeps serving the same target copy and finishes.
        view = self.reopen()
        self.assertEqual(view.placements()['B'][3], target_copy)
        self.assertEqual(view.advance_drain(), 'progress')  # A moves to b
        self.assertEqual(view.advance_drain(), 'drained')
        self.assertEqual(view.placements()['A'][1], 'b')
        self.assertEqual(view.placements()['B'][1], 'd')
        self.assertEqual(view.placements()['C'][1], 'c')
        self.assertEqual(view.placements()['E'][1], 'e')
        self.assertEqual(self.copies_per_group(), {'A': 1, 'B': 1, 'C': 1, 'E': 1})
        self.assertEqual(self.sim.copies_on('a'), {})
        with self.assertRaises(ValueError):
            view.begin_drain('a')
        # A group allowed only on the retired node has nowhere to land.
        self.bump_allocation('rollout', 1)
        self.assertEqual(view.admit('F', 'rollout', 1, {'a'}), 'no_placement')

        # Every migration created the new copy before removing the old one.
        created = [w for w in self.sim.writes if w[0] == 'create']
        removed = [w for w in self.sim.writes if w[0] == 'remove']
        # B's target was created before b's copy was removed, and A's target
        # was created before a's copy was removed.
        self.assertEqual(created[3][2][3], removed[0][1])
        self.assertEqual(created[5][2][3], removed[1][1])


class RemainingMoveBudgetTests(PlacementTestBase):
    NODES = {'a': 4, 'b': 4, 'c': 2, 'd': 2, 'e': 4}

    def test_reopen_keeps_the_remaining_move_budget(self):
        self.approve('r', 12, 12)
        self.assertEqual(self.view.admit('A', 'r', 4, {'a', 'b'}), 'placed')
        self.assertEqual(self.view.admit('B', 'r', 2, {'b', 'c', 'd'}), 'placed')
        self.assertEqual(self.view.admit('F', 'r', 2, {'c', 'e'}), 'placed')
        self.assertEqual(self.view.admit('G', 'r', 2, {'d', 'e'}), 'placed')
        self.assertEqual(self.view.placements()['F'][1], 'c')
        self.assertEqual(self.view.placements()['G'][1], 'd')

        self.assertEqual(self.view.begin_drain('a'), 'started')
        self.assertEqual(self.view.advance_drain(), 'progress')
        # The group on c was the first movable blocker and moved to e.
        self.assertEqual(self.view.placements()['F'][1], 'e')

        view = self.reopen()
        # c just became empty, but filling it would force three more moves
        # (G->e, B->d, A->b) while only two remain: no_placement.
        self.assertEqual(view.admit('H', 'r', 1, {'c'}), 'no_placement')
        self.assertNotIn('H', view.placements())
        self.assertEqual(view.advance_drain(), 'progress')  # B -> c
        self.assertEqual(view.advance_drain(), 'drained')   # A -> b
        self.assertEqual(view.placements()['A'][1], 'b')
        self.assertEqual(view.placements()['B'][1], 'c')
        self.assertEqual(self.sim.copies_on('a'), {})


class PlacementApiTests(PlacementTestBase):
    NODES = {'a': 4, 'b': 4}

    def test_topology_and_argument_validation(self):
        with self.assertRaises(ValueError):
            PlacementView(self.path, {'a': 4, 'b': 5}, self.sim)
        with self.assertRaises(ValueError):
            PlacementView(self.path, {'a': 4}, self.sim)
        with self.assertRaises(ValueError):
            PlacementView(self.path, {'a': 4, 'b': True}, self.sim)
        with self.assertRaises(ValueError):
            PlacementView(self.path, {'a': 4, 'b': 0}, self.sim)

        self.approve('p', 4, 8)
        with self.assertRaises(ValueError):
            self.view.admit('', 'p', 1, {'a'})
        with self.assertRaises(ValueError):
            self.view.admit('g', '', 1, {'a'})
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', 0, {'a'})
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', True, {'a'})
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', 1, set())
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', 1, {'z'})
        with self.assertRaises(ValueError):
            self.view.begin_drain('z')

    def test_idempotent_admission_and_conflicts(self):
        self.approve('p', 4, 8)
        self.assertEqual(self.view.admit('g', 'p', 2, {'a', 'b'}), 'placed')
        copy_id = self.view.placements()['g'][3]
        writes = len(self.sim.writes)
        self.assertEqual(self.view.admit('g', 'p', 2, {'b', 'a'}), 'placed')
        self.assertEqual(len(self.sim.writes), writes)
        self.assertEqual(self.view.placements()['g'][3], copy_id)
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', 1, {'a', 'b'})
        with self.assertRaises(ValueError):
            self.view.admit('g', 'p', 2, {'a'})

    def test_quota_and_no_placement_do_not_create_copies(self):
        self.approve('p', 2, 8)
        self.assertEqual(self.view.admit('g', 'p', 3, {'a'}), 'quota')
        self.assertEqual(self.sim.inventory(), {})
        self.assertEqual(self.view.admit('g', 'p', 2, {'a'}), 'placed')
        self.bump_allocation('p', 2)
        self.assertEqual(self.view.admit('h', 'p', 3, {'a'}), 'quota')
        self.assertEqual(self.copies_per_group(), {'g': 1})
        self.bump_allocation('p', 3)
        self.assertEqual(self.view.admit('h', 'p', 3, {'a'}), 'no_placement')
        self.assertEqual(self.copies_per_group(), {'g': 1})

    def test_at_most_eight_groups(self):
        self.approve('p', 16, 16)
        for index in range(4):
            self.assertEqual(self.view.admit('g%d' % index, 'p', 1, {'a'}), 'placed')
        for index in range(4, 8):
            self.assertEqual(self.view.admit('g%d' % index, 'p', 1, {'b'}), 'placed')
        with self.assertRaises(ValueError):
            self.view.admit('g8', 'p', 1, {'a', 'b'})


if __name__ == '__main__':
    unittest.main()

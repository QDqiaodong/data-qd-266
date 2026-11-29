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

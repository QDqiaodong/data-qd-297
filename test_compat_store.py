import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import CurrentPolicy, IncompatiblePolicy, LegacyPolicy, Policies
from demo import exercise


class CompatibilityTests(unittest.TestCase):
    def test_legacy_write_preserves_private_field_and_rejects_conflict(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp) / 'policies.db'), CurrentPolicy(4, 4, 2200))

    def test_current_version_can_clear_optional_field_and_restore_legacy_admission(self):
        with TemporaryDirectory() as tmp:
            policies = Policies(Path(tmp) / 'policies.db')
            policies.write_current('probe', CurrentPolicy(3, 0, 2500))
            with self.assertRaises(IncompatiblePolicy):
                policies.write_legacy('probe', LegacyPolicy(1, 10))
            policies.write_current('probe', CurrentPolicy(3, 0, None))
            policies.write_legacy('probe', LegacyPolicy(1, 10))
            self.assertEqual(policies.read_current('probe'), CurrentPolicy(1, 10, None))
            self.assertIsNone(policies.read_legacy('missing'))

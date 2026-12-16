"""Tests for the local configuration validator."""
import tempfile
import unittest
from pathlib import Path

from tools.config_check import REQUIRED_DIRECTORIES, validate


class ConfigCheckTests(unittest.TestCase):
    def test_valid_project_layout_and_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in REQUIRED_DIRECTORIES:
                (root / name).mkdir()
            (root / "pyproject.toml").write_text(
                '[project]\nname="LiveCold"\nversion="1.0.0"\ndependencies=[]\n',
                encoding="utf-8",
            )
            (root / "main.py").write_text("def main(): pass\n", encoding="utf-8")
            self.assertEqual(validate(root), [])

    def test_reports_missing_or_invalid_configuration(self):
        with tempfile.TemporaryDirectory() as temporary:
            issues = validate(Path(temporary))
            self.assertTrue(any("missing" in issue for issue in issues))
            self.assertTrue(any("pyproject.toml" in issue for issue in issues))
            self.assertTrue(any("main.py" in issue for issue in issues))


if __name__ == "__main__":
    unittest.main()

import shutil
import subprocess
import unittest

from tests.helpers import ROOT


@unittest.skipUnless(shutil.which("git") and (ROOT / ".git").exists(), "not a git checkout")
class TestGitignoreDoesNotHideSource(unittest.TestCase):
    def test_no_source_file_is_ignored(self):
        """Regression: a bare `data/` pattern in .gitignore also ignored the dhp/data package, so it was
        never committed and CI failed with ModuleNotFoundError. Every .py/.yaml source file must be trackable."""
        files = [str(p.relative_to(ROOT)) for pat in ("dhp/**/*.py", "dhp/**/*.yaml", "tests/*.py", "scripts/*.py", "configs/*.yaml")
                 for p in ROOT.glob(pat) if "__pycache__" not in p.parts]
        self.assertGreater(len(files), 40)
        r = subprocess.run(["git", "check-ignore", "--no-index", *files], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(r.stdout.strip(), "", f"ignored by .gitignore: {r.stdout}")

    def test_generated_data_dir_is_still_ignored(self):
        r = subprocess.run(["git", "check-ignore", "--no-index", "data/source.npz"], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(r.stdout.strip(), "data/source.npz")


if __name__ == "__main__":
    unittest.main()

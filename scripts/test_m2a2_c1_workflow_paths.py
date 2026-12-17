import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/m2a2-c1-calibration.yml"


class C1WorkflowGoModulePathTests(unittest.TestCase):
    def test_every_go_test_and_build_starts_in_a_module_directory(self):
        workflow = WORKFLOW.read_text()
        directories = re.findall(r"\(cd ([^ )]+) && go (?:test|build)\b", workflow)
        self.assertTrue(directories, "workflow should declare Go test/build commands")
        self.assertEqual(set(directories), {"ingestor", "sdk/go", "tools/m1c-reducer"})
        for directory in directories:
            with self.subTest(directory=directory):
                self.assertTrue(
                    (ROOT / directory / "go.mod").is_file(),
                    f"Go command directory {directory!r} must contain go.mod",
                )


if __name__ == "__main__":
    unittest.main()

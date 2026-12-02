"""Packet logs and FSV files must stay out of the publicly served www/ folder."""

import ast
from pathlib import Path
import unittest

PACKAGE = Path(__file__).resolve().parents[1] / "custom_components/ehs_sentinel"


def const_value(name):
    tree = ast.parse((PACKAGE / "const.py").read_text(encoding="utf-8"))
    namespace = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in ("DOMAIN", name) for target in node.targets
        ):
            exec(compile(ast.Module([node], []), "const.py", "exec"), namespace)
    return namespace[name]


class FilesDirTest(unittest.TestCase):
    def test_files_dir_is_outside_www(self):
        self.assertEqual(const_value("FILES_DIR"), ("ehs_sentinel", "logs"))

    def test_no_code_path_writes_under_www(self):
        for path in PACKAGE.glob("*.py"):
            with self.subTest(path=path.name):
                self.assertNotIn('"www"', path.read_text(encoding="utf-8"))

    def test_service_descriptions_name_the_files_dir(self):
        for path in [PACKAGE / "services.yaml", *PACKAGE.glob("translations/*.json")]:
            with self.subTest(path=path.name):
                self.assertNotIn("www/ehs_sentinel", path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()

import json
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
AI_DIR = ROOT / "pi"


class AiResourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.documents = {
            path.name: json.loads(path.read_text(encoding="utf-8"))
            for path in sorted(AI_DIR.glob("*.json"))
        }

    def assert_non_empty_string(self, value: object) -> None:
        self.assertIsInstance(value, str)
        self.assertTrue(value.strip())

    def test_glossary_patterns_are_unique_and_compile(self) -> None:
        patterns = self.documents["brawl-stars-glossary.json"]["patterns"]
        self.assertIsInstance(patterns, list)
        self.assertTrue(patterns)
        identifiers = [rule["id"] for rule in patterns]
        self.assertEqual(len(identifiers), len(set(identifiers)))
        for rule in patterns:
            with self.subTest(pattern=rule["id"]):
                self.assert_non_empty_string(rule["id"])
                self.assert_non_empty_string(rule["pattern"])
                self.assert_non_empty_string(rule["translation"])
                self.assertRegex(rule["flags"], r"^[gimsuy]+$")
                compiled = re.compile(
                    rule["pattern"],
                    re.IGNORECASE if "i" in rule["flags"] else 0,
                )
                placeholders = {int(index) for index in re.findall(r"\{(\d+)\}", rule["translation"])}
                self.assertTrue(all(0 < index <= compiled.groups for index in placeholders))


if __name__ == "__main__":
    unittest.main()

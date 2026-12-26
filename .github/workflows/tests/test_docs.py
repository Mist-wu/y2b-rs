import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


class DocsTests(unittest.TestCase):
    def test_relative_links_resolve(self) -> None:
        for document in [*ROOT.glob("*.md"), *ROOT.glob("docs/**/*.md")]:
            text = document.read_text(encoding="utf-8")
            for target in re.findall(r"\]\(([^)\s]+)\)", text):
                if re.match(r"[a-z]+:|#", target):
                    continue
                with self.subTest(document=document.name, target=target):
                    self.assertTrue((document.parent / target.split("#")[0]).exists())


if __name__ == "__main__":
    unittest.main()

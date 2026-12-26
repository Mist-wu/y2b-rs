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

    def test_every_resource_is_checked_deployed_and_required_at_startup(self) -> None:
        # 漏掉任何一处，新资源会在部署后缺失，或改动后不被依赖基线发现。
        consumers = {
            "deploy/deploy-app.sh": 4,  # 预检、安装（源和目标）、基线更新
            "deploy/y2b-watch.service": 1,
            "src/check.rs": 1,
        }
        for resource in sorted(path.name for path in AI_DIR.iterdir()):
            for consumer, minimum in consumers.items():
                if (consumer, resource) == ("src/check.rs", "policy.json"):
                    continue  # 由 ai.policy 配置项直接指定
                with self.subTest(resource=resource, consumer=consumer):
                    text = (ROOT / consumer).read_text(encoding="utf-8")
                    # 前缀断言避免 audit-policy.json 顶替 policy.json。
                    found = re.findall(rf"(?<![\w-]){re.escape(resource)}", text)
                    self.assertGreaterEqual(len(found), minimum)


if __name__ == "__main__":
    unittest.main()

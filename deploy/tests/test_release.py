import io
import os
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "release.sh"
STUB = """#!/usr/bin/env bash
printf '%s\\n' "$(basename "$0") $*" >> "$RELEASE_TEST_LOG"
if [[ "$*" == *'tar -xf'* ]]; then cat > "$RELEASE_TEST_LOG.tar"; fi
if [[ "$*" == *"${RELEASE_TEST_FAIL:-never-matches}"* ]]; then exit 7; fi
"""


class ReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.repo, self.log = root / "repo", root / "log"
        (self.repo / "deploy").mkdir(parents=True)
        (self.repo / "pi").mkdir()
        shutil.copy(SCRIPT, self.repo / "deploy/release.sh")
        for name in ("pi/policy.json", "config.example.toml", "Cargo.lock"):
            (self.repo / name).write_text("committed\n")
        stubs = root / "bin"
        stubs.mkdir()
        for name in ("cargo", "ssh", "scp"):
            (stubs / name).write_text(STUB)
            (stubs / name).chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{stubs}:{os.environ['PATH']}",
            "RELEASE_TEST_LOG": str(self.log),
            "GIT_CONFIG_GLOBAL": "/dev/null",
        }
        self.git("init", "-q")
        self.git("add", ".")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "x")
        self.revision = self.git("rev-parse", "--short=12", "HEAD").strip()

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=self.repo, env=self.env, check=True, capture_output=True, text=True
        ).stdout

    def release(self, **env: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["bash", "deploy/release.sh", "host"],
            cwd=self.repo,
            env={**self.env, **env},
            capture_output=True,
            text=True,
        )

    def test_binary_resources_and_scripts_come_from_one_commit(self) -> None:
        result = self.release()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text().splitlines()
        self.assertEqual([call.split()[0] for call in calls], ["cargo", "ssh", "scp", "ssh"])
        self.assertIn(f"deploy/deploy-app.sh /tmp/y2b-{self.revision}", calls[-1])
        with tarfile.open(fileobj=io.BytesIO(Path(f"{self.log}.tar").read_bytes())) as archive:
            names = set(archive.getnames())
        self.assertLessEqual(
            {"pi/policy.json", "deploy/release.sh", "config.example.toml", "Cargo.lock"}, names
        )

    def test_uncommitted_changes_never_reach_the_server(self) -> None:
        (self.repo / "pi/policy.json").write_text("edited\n")
        result = self.release()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("未提交", result.stderr)
        self.assertFalse(self.log.exists())

    def test_failed_build_or_transfer_stops_before_deploying(self) -> None:
        for step in ("zigbuild", "tar -xf", "release/y2b"):
            with self.subTest(step=step):
                self.log.unlink(missing_ok=True)
                self.assertNotEqual(self.release(RELEASE_TEST_FAIL=step).returncode, 0)
                self.assertNotIn("deploy-app.sh", self.log.read_text())


if __name__ == "__main__":
    unittest.main()

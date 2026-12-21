import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("doctor", Path(__file__).resolve().parents[1] / "download-doctor.py")
doctor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(doctor)


class DownloadDoctorTests(unittest.TestCase):
    def diagnose(self, results, mode="repair", parser=False, controls=("control",), proxy=False):
        probe = Mock()
        probe.sample.side_effect = lambda binary, family, url, captions=False: results.get(
            (binary, family, url, captions), (False, False))
        latest = Mock(return_value=("new", "a" * 64))
        result = doctor.diagnose((mode, "base", "old", None, list(controls), "original", parser, proxy), probe, latest)
        return result, probe.sample, latest

    def test_route_needs_both_samples_on_one_family(self):
        for family in (4, 6):
            results = {("old", family, url, False): (True, False) for url in ("control", "original")}
            result, sample, latest = self.diagnose(results)
            self.assertEqual(result, {"outcome": "route", "family": family})
            for route in (4, 6):
                sample.assert_any_call("old", route, "control")
            latest.assert_not_called()
            results.pop(("old", family, "original", False))
            self.assertEqual(self.diagnose(results)[0], {"outcome": "wait"})

    def test_any_control_proves_the_route(self):
        results = {("old", None, url, False): (True, False) for url in ("backup", "original")}
        result, sample, _ = self.diagnose(results, controls=("blocked", "backup"))
        self.assertEqual(result, {"outcome": "healthy"})
        sample.assert_any_call("old", None, "blocked")
        results.pop(("old", None, "original", False))
        self.assertEqual(self.diagnose(results, controls=("blocked", "backup"))[0], {"outcome": "wait"})
        self.assertEqual(self.diagnose(results, controls=("blocked",))[0], {"outcome": "wait"})

    def test_proxy_is_last_resort_after_both_families(self):
        results = {("old", "proxy", url, False): (True, False) for url in ("control", "original")}
        self.assertEqual(self.diagnose(results)[0], {"outcome": "wait"})
        result, sample, _ = self.diagnose(results, proxy=True)
        self.assertEqual(result, {"outcome": "proxy"})
        for route in (4, 6):
            sample.assert_any_call("old", route, "control")
        self.assertEqual(self.diagnose(results, mode="confirm", proxy=True)[0], {"outcome": "confirmed"})
        results[("old", 4, "control", False)] = results[("old", 4, "original", False)] = (True, False)
        self.assertEqual(self.diagnose(results, proxy=True)[0], {"outcome": "route", "family": 4})
        results.pop(("old", "proxy", "original", False))
        results.pop(("old", 4, "original", False))
        self.assertEqual(self.diagnose(results, proxy=True)[0], {"outcome": "wait"})

    def test_proxy_route_passes_proxy_flag(self):
        commands = []

        def run(cmd, stdout, stderr):
            commands.append(cmd)
            Path(cmd[cmd.index("-o") + 1]).with_suffix(".mp4").write_bytes(b"media")
            return Mock(returncode=0)

        with tempfile.TemporaryDirectory() as work, patch.object(doctor.subprocess, "run", side_effect=run):
            probe = doctor.Probe(Path(work), Path(work) / "absent", "socks5h://127.0.0.1:40000")
            self.assertEqual(probe.sample("binary", "proxy", "url"), (True, False))
            self.assertEqual(probe.sample("binary", 4, "url"), (True, False))
        self.assertIn("socks5h://127.0.0.1:40000", commands[0])
        self.assertNotIn("-4", commands[0])
        self.assertIn("-4", commands[1])
        self.assertNotIn("--proxy", commands[1])

    def test_upgrade_requires_media_and_english_cues(self):
        results = {("old", None, "original", False): (False, True)}
        for url in ("control", "original"):
            results["new", None, url, False] = (True, False)
        self.assertEqual(self.diagnose(results)[0], {"outcome": "wait"})
        results["new", None, "control", True] = (True, False)
        self.assertEqual(self.diagnose(results)[0], {"outcome": "upgrade", "digest": "a" * 64})
        results.pop(("new", None, "original", False))
        self.assertEqual(self.diagnose(results)[0], {"outcome": "wait"})

    def test_wrong_digest_never_creates_executable(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work) / "yt-dlp"
            binary = b"untrusted"
            digest = hashlib.sha256(b"different").hexdigest()
            release = {"tag_name": "2026.11.23", "assets": [{
                "name": "yt-dlp_linux", "digest": "sha256:" + digest, "size": len(binary),
                "browser_download_url": "https://github.com/yt-dlp/yt-dlp/releases/download/2026.11.23/yt-dlp_linux"}]}
            with (patch.object(doctor.platform, "system", return_value="Linux"),
                  patch.object(doctor.platform, "machine", return_value="x86_64"),
                  patch.object(doctor.subprocess, "check_output", return_value="2026.10.26") as version,
                  patch.object(doctor.urllib.request, "urlopen", side_effect=[
                      io.BytesIO(json.dumps(release).encode()), io.BytesIO(binary)])):
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    doctor.newer_release(base, base)
                self.assertEqual(version.call_count, 1)
            self.assertFalse((base.parent / ".y2b-yt-dlp" / digest / "yt-dlp").exists())

    @patch.object(doctor.time, "sleep")
    def test_player_retry_requires_fresh_media(self, sleep):
        for error, success, attempts in [
            ("Video unavailable. This content isn’t available.", True, 2),
            ("This content isn't available.", False, 2),
            ("Private video", False, 1),
        ]:
            directories = []

            def run(cmd, stdout, stderr):
                path = Path(cmd[cmd.index("-o") + 1]).with_suffix(".mp4")
                directories.append(path.parent)
                if len(directories) == 1:
                    path.write_bytes(b"incomplete")
                    stdout.write(f"ERROR: [youtube] id: {error}\n".encode())
                    return Mock(returncode=1)
                if success:
                    path.write_bytes(b"media")
                return Mock(returncode=0)

            with tempfile.TemporaryDirectory() as work, patch.object(doctor.subprocess, "run", side_effect=run):
                probe = doctor.Probe(Path(work), Path(work) / "absent")
                self.assertEqual(probe.sample("binary", 4, "url"), (success, False))
            self.assertEqual(len(directories), attempts)
            self.assertEqual(len(set(directories)), attempts)
        self.assertEqual(sleep.call_count, 2)

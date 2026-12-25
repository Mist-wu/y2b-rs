"""On-demand yt-dlp diagnostics. stdout is one JSON result, never downloader logs."""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(256 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def release_version(tag):
    if not re.fullmatch(r"20\d\d\.\d\d\.\d\d(?:\.\d+)?", tag):
        raise ValueError("unsupported release tag")
    return tuple(map(int, tag.split(".")))


def newer_release(base, current):
    if (platform.system(), platform.machine()) != ("Linux", "x86_64"):
        raise ValueError("automatic update requires Linux x86_64")
    api = "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest"
    with urllib.request.urlopen(api, timeout=20) as response:
        release = json.loads(response.read(1024 * 1024))
    tag = release["tag_name"]
    version = subprocess.check_output([current, "--version"], text=True).strip()
    if release_version(tag) <= release_version(version):
        return None
    asset, = [a for a in release["assets"] if a["name"] == "yt-dlp_linux"]
    url = f"https://github.com/yt-dlp/yt-dlp/releases/download/{tag}/yt-dlp_linux"
    digest = asset["digest"].removeprefix("sha256:")
    if (release.get("prerelease") or release.get("draft")
            or asset["browser_download_url"] != url or not re.fullmatch("[0-9a-f]{64}", digest)
            or not 0 < asset["size"] <= 128 * 1024 * 1024):
        raise ValueError("unexpected release asset")
    directory = base.parent / ".y2b-yt-dlp" / digest
    directory.mkdir(mode=0o755, parents=True, exist_ok=True)
    dest = directory / "yt-dlp"
    if not dest.exists():
        with tempfile.NamedTemporaryFile(dir=directory, delete=False) as out:
            tmp = Path(out.name)
        try:
            with urllib.request.urlopen(url, timeout=30) as response, tmp.open("wb") as out:
                total = 0
                for block in iter(lambda: response.read(256 * 1024), b""):
                    total += len(block)
                    if total > asset["size"]:
                        raise ValueError("asset exceeds declared size")
                    out.write(block)
                if total != asset["size"]:
                    raise ValueError("incomplete asset")
                out.flush()
                os.fsync(out.fileno())
            if file_hash(tmp) != digest:
                raise ValueError("asset checksum mismatch")
            tmp.chmod(0o755)
            os.replace(tmp, dest)
        finally:
            tmp.unlink(missing_ok=True)
    if file_hash(dest) != digest or subprocess.check_output([dest, "--version"], text=True).strip() != tag:
        raise ValueError("cached release does not match official artifact")
    return dest, digest


class Probe:
    def __init__(self, work, cookies, proxy=None):
        self.work = work
        self.proxy = proxy
        self.cookies = work / "cookies.txt"
        if cookies.is_file():
            shutil.copyfile(cookies, self.cookies)
            self.cookies.chmod(0o600)

    def sample(self, binary, family, url, captions=False):
        # Mirror the pipeline: only a 403/429 refusal switches to the anonymous
        # client, so a passing sample means a real job can use this route.
        parser = False
        for anonymous in (False, True):
            ok, client_parser, refused = self._client(binary, family, url, captions, anonymous)
            if ok:
                return True, False
            parser |= client_parser
            if not refused:
                break
        return False, parser

    def _client(self, binary, family, url, captions, anonymous):
        # A transient player refusal can affect either sample. Retry once in a
        # fresh directory, without relaxing the two-sample recovery criterion.
        ok, parser, transient, refused = self._attempt(binary, family, url, captions, anonymous)
        if not ok and transient:
            time.sleep(3)
            ok, second_parser, _, refused = self._attempt(binary, family, url, captions, anonymous)
            parser |= second_parser
        return ok, parser, refused

    def _attempt(self, binary, family, url, captions, anonymous):
        with tempfile.TemporaryDirectory(dir=self.work) as directory:
            root = Path(directory)
            cmd = [binary, "--ignore-config", "--js-runtimes", "node", "--no-playlist", "--no-progress",
                   "--socket-timeout", "15", "--retries", "0", "--fragment-retries", "0",
                   "--extractor-retries", "0", "-o", str(root / "sample.%(ext)s")]
            if not anonymous:
                cmd.extend(["--extractor-args", "youtube:player_client=web_creator"])
                if self.cookies.exists():
                    cmd.extend(["--cookies", self.cookies])
            if family == "proxy":
                cmd.extend(["--proxy", self.proxy])
            elif family:
                cmd.append(f"-{family}")
            if captions:
                cmd.extend(["--skip-download", "--write-subs", "--write-auto-subs",
                            "--sub-langs", "en,en-orig", "--sub-format", "vtt"])
            else:
                # YouTube may serve only the first minute and refuse the rest, which
                # --test cannot see. Download the smallest video stream in full.
                cmd.extend(["--no-part", "-f", "worstvideo[protocol^=https]/worstvideo/worst"])
            # The Rust caller owns the whole process group and the overall deadline.
            with (root / "log").open("w+b") as log:
                code = subprocess.run([*cmd, "--", url], stdout=log, stderr=subprocess.STDOUT).returncode
                log.seek(max(0, log.tell() - 16384))
                detail = log.read().decode(errors="replace").lower()
            parser = any(s in detail for s in ("n challenge", "nsig extraction", "signature extraction",
                                                "signature solving", "challenge solving"))
            if captions:
                valid = False
                for path in root.glob("sample.*.vtt"):
                    body = path.read_bytes()
                    if body.lstrip().startswith(b"WEBVTT") and b"-->" in body:
                        valid = True
                        break
            else:
                valid = any(p.is_file() and p.suffix not in (".part", ".ytdl")
                            and p.stat().st_size > 0 for p in root.glob("sample.*"))
            transient = code == 1 and any(
                line.startswith("error: [youtube] ") and line.replace("’", "'").endswith(
                    (": this content isn't available.", ": video unavailable. this content isn't available."))
                for line in detail.splitlines())
            # A refused player API reports its status on a WARNING line only; the
            # final error is then a missing format.
            errors = [line for line in detail.splitlines() if line.startswith("error: ")]
            no_formats = any("requested format is not available" in line or "no video formats found" in line
                             for line in errors)
            refused = any("http error 403" in line or "http error 429" in line
                          for line in (detail.splitlines() if no_formats else errors))
            return code == 0 and valid, parser, transient, refused


def diagnose(args, probe, latest=newer_release):
    mode, base, active, family, controls, affected, parser_hint, proxy = args

    def control_sample(binary, route):
        # YouTube can refuse one control video from a datacenter IP while the
        # route still serves others; any passing control proves the route.
        parser = False
        for url in controls:
            ok, error_parser = probe.sample(binary, route, url)
            if ok:
                return True, False
            parser |= error_parser
        return False, parser

    control_ok, control_parser = control_sample(active, family)
    video_ok, video_parser = probe.sample(active, family, affected)
    if control_ok and video_ok:
        return {"outcome": "healthy"}
    parser = (control_parser and not control_ok) or (video_parser and not video_ok)
    if mode == "confirm" and (parser or (not control_ok and not video_ok)):
        return {"outcome": "confirmed"}

    if not parser:
        # Always compare both families, with the same control and a fresh media URL.
        # The configured proxy is the last resort when YouTube refuses the server IP.
        routes = []
        for candidate in (4, 6, "proxy") if proxy else (4, 6):
            works, error_parser = control_sample(active, candidate)
            routes.append((candidate, works))
            parser |= error_parser and not works
        for candidate, works in routes:
            if works and probe.sample(active, candidate, affected)[0]:
                if mode == "confirm":
                    return {"outcome": "confirmed"}
                if candidate == "proxy":
                    return {"outcome": "proxy"}
                return {"outcome": "route", "family": candidate}
        # A single unavailable video cannot establish a network-wide outage.
        if mode == "confirm" and (control_ok or video_ok) and not parser:
            return {"outcome": "healthy"}
    if mode == "confirm":
        return {"outcome": "confirmed"}
    if parser or (parser_hint and not (control_ok or video_ok)):
        asset = latest(base, active)
        if asset:
            binary, digest = asset
            if (control_sample(binary, family)[0] and probe.sample(binary, family, affected)[0]
                    and any(probe.sample(binary, family, url, captions=True)[0]
                            for url in (affected, *controls))):
                return {"outcome": "upgrade", "digest": digest}
    return {"outcome": "wait"}


def main():
    mode, base, active, family, cookies, controls, proxy, video, parser = sys.argv[1:]
    controls = controls.split(",")
    if (mode not in ("confirm", "repair") or not re.fullmatch(r"[A-Za-z0-9_-]{11}", video)
            or not all(controls)):
        raise ValueError("invalid repair input")
    family = {"0": None, "4": 4, "6": 6, "proxy": "proxy"}[family]
    if family == "proxy" and not proxy:
        raise ValueError("proxy route without proxy")
    with tempfile.TemporaryDirectory(prefix="y2b-probe-") as work:
        result = diagnose((mode, Path(base), Path(active), family, controls,
                           "https://www.youtube.com/watch?v=" + video, parser == "parser", bool(proxy)),
                          Probe(Path(work), Path(cookies), proxy or None))
    print(json.dumps(result))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Raw errors may include signed playback URLs or request headers.
        sys.exit("download probe failed: " + type(error).__name__)

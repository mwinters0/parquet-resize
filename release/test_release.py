"""Tests of `release.py`: the archive, the checks a draft and a publication must pass, and the
workflows' step lines held to the script's command line. GitHub is a fake (`FakeGh`); nothing
here builds, runs a container or reaches the network.

    python3 -m unittest discover -s release -t release
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import shlex
import sys
import tarfile
import tempfile
import unittest
import unittest.mock
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release as r  # noqa: E402

SHA = "a" * 40
OTHER = "b" * 40
V = "1.2.3"
WORKFLOWS = r.REPO / ".github" / "workflows"


def asset(name: str, state: str = "uploaded", id: int = 1, digest: str | None = None) -> dict:
    return {"name": name, "state": state, "id": id, "digest": digest}


def draft(tag: str = "v1.2.3", commit: str = SHA, published: bool = False, assets: list[dict] | None = None) -> dict:
    if assets is None:
        assets = [asset(n, id=i) for i, n in enumerate(r.expected_assets(tag[1:]))]
    return {"id": 7, "tag_name": tag, "draft": not published, "target_commitish": commit, "assets": assets}


def annotated(message: str = "Initial release", commit: str = SHA) -> r.Tag:
    return r.Tag("v1.2.3", True, commit, message)


class FakeGh(r.Gh):
    """The API as a dictionary of paths, recording what is sent."""

    def __init__(self, responses: dict[str, Any], files: dict[int, bytes] | None = None):
        super().__init__("owner/name")
        self.responses, self.files, self.calls = responses, files or {}, []

    def api(self, path: str, *, method: str = "GET", payload: Any = None, paginate: bool = False) -> Any:
        self.calls.append((method, path, payload))
        return self.responses.get(path)

    def download_asset(self, asset_id: int, dest: Path) -> None:
        dest.write_bytes(self.files[asset_id])


class Names(unittest.TestCase):
    def test_the_assets_are_both_archives_and_the_checksums(self):
        self.assertEqual(
            r.expected_assets(V),
            ["parquet-resize-v1.2.3-aarch64-unknown-linux-gnu.tar.xz",
             "parquet-resize-v1.2.3-x86_64-unknown-linux-gnu.tar.xz", "SHA256SUMS"],
        )  # fmt: skip

    def test_the_image_tags(self):
        self.assertEqual(r.release_tags(V), ["1.2.3", "1.2", "latest"])
        self.assertEqual(r.image_name("Owner/Name"), "ghcr.io/owner/name")

    def test_a_target_is_built_only_on_its_own_architecture(self):
        self.assertEqual(r.native(None, "aarch64"), "aarch64-unknown-linux-gnu")
        self.assertEqual(r.native("x86_64-unknown-linux-gnu", "x86_64"), "x86_64-unknown-linux-gnu")
        with self.assertRaises(r.ReleaseError):
            r.native("aarch64-unknown-linux-gnu", "x86_64")
        with self.assertRaises(r.ReleaseError):
            r.host_target("riscv64")

    def test_the_ref_is_a_full_commit_and_the_checkout(self):
        self.assertEqual(r.check_ref(SHA, SHA), SHA)
        for bad in (None, "", "main", SHA[:12], "v1.2.3"):
            with self.assertRaises(r.ReleaseError):
                r.check_ref(bad, SHA)
        with self.assertRaises(r.ReleaseError):
            r.check_ref(SHA, OTHER)


class Pins(unittest.TestCase):
    def test_the_repo_pins_read(self):
        self.assertRegex(r.cargo_version(), r"^\d+\.\d+\.\d+$")
        self.assertRegex(r.rust_version(), r"^\d+\.\d+\.\d+$")
        self.assertTrue(r.source_url().startswith("https://github.com/"))
        r.check_bases(r.BUILD_FILE.read_text(), r.IMAGE_FILE.read_text())

    def test_the_runtime_image_is_the_build_images_debian(self):
        d = "0" * 64
        build = f"ARG DEBIAN=docker.io/library/debian:trixie-slim@sha256:{d}\n"
        r.check_bases(build, f"ARG DISTROLESS=gcr.io/distroless/cc-debian13@sha256:{d}\n")
        with self.assertRaisesRegex(r.ReleaseError, "Debian 12"):
            r.check_bases(build, f"ARG DISTROLESS=gcr.io/distroless/cc-debian12@sha256:{d}\n")
        with self.assertRaisesRegex(r.ReleaseError, "digest-pinned"):
            r.check_bases("ARG DEBIAN=debian:trixie-slim\n", f"ARG DISTROLESS=gcr.io/distroless/cc-debian13@sha256:{d}\n")


class Archive(unittest.TestCase):
    def make(self, tmp: Path, mtime: int = 1_700_000_000) -> bytes:
        src = tmp / "src"
        src.mkdir(exist_ok=True)
        (src / "parquet-resize").write_bytes(b"\x7fELF binary")
        (src / "LICENSE").write_text("Apache-2.0\n")
        files = [r.Member("parquet-resize", src / "parquet-resize", 0o755), r.Member("LICENSE", src / "LICENSE", 0o644)]
        dest = tmp / "a.tar.xz"
        r.write_archive(dest, "stem", files, mtime)
        return dest.read_bytes()

    def test_an_archive_is_deterministic_and_laid_out(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            first, second = self.make(Path(a)), self.make(Path(b))
            self.assertEqual(first, second)
            with tarfile.open(Path(a) / "a.tar.xz") as tar:
                r.check_layout(tar.getnames(), "stem")
                members = tar.getmembers()
                self.assertEqual([m.name for m in members], ["stem", "stem/LICENSE", "stem/parquet-resize"])
                self.assertEqual({(m.uid, m.gid, m.uname, m.mtime) for m in members}, {(0, 0, "root", 1_700_000_000)})
                self.assertEqual(tar.getmember("stem/parquet-resize").mode, 0o755)

    def test_a_layout_with_more_or_less_is_refused(self):
        with self.assertRaises(r.ReleaseError):
            r.check_layout(["stem", "stem/parquet-resize"], "stem")
        with self.assertRaises(r.ReleaseError):
            r.check_layout(["stem", "stem/LICENSE", "stem/parquet-resize", "stem/extra"], "stem")

    def test_checksums_cover_exactly_the_archives(self):
        with tempfile.TemporaryDirectory() as tmp:
            dist = Path(tmp)
            for t in r.TARGETS:
                (dist / r.archive_name(V, t)).write_bytes(t.encode())
            with redirect_stderr(io.StringIO()), unittest.mock.patch("sys.stdout", io.StringIO()):
                r.step_checksums(sorted(r.TARGETS), dist, V)
            lines = (dist / r.CHECKSUMS).read_text().splitlines()
            self.assertEqual(len(lines), 2)
            for line in lines:
                digest, name = line.split("  ")
                self.assertEqual(digest, hashlib.sha256((dist / name).read_bytes()).hexdigest())
            (dist / "stray.tar.xz").write_bytes(b"")
            with self.assertRaisesRegex(r.ReleaseError, "stray"):
                r.step_checksums(sorted(r.TARGETS), dist, V)


class Draft(unittest.TestCase):
    def test_a_free_version_is_drafted(self):
        self.assertEqual(r.plan_draft(V, [draft("v1.2.2", published=True)]), "v1.2.3")

    def test_a_version_with_a_release_is_refused(self):
        with self.assertRaisesRegex(r.ReleaseError, "a draft"):
            r.plan_draft(V, [draft()])
        with self.assertRaisesRegex(r.ReleaseError, "published"):
            r.plan_draft(V, [draft(published=True)])

    def test_pages_are_flattened(self):
        self.assertEqual(r.flatten_pages([[{"a": 1}], [{"b": 2}]]), [{"a": 1}, {"b": 2}])
        self.assertEqual(r.flatten_pages([]), [])


class Publish(unittest.TestCase):
    def test_a_matching_draft_is_published_with_the_annotation(self):
        plan = r.plan_publish("v1.2.3", annotated("Initial release\n"), [draft()], V)
        self.assertEqual((plan.release["id"], plan.body), (7, "Initial release"))

    def test_a_signature_is_not_part_of_the_body(self):
        msg = "Notes\n-----BEGIN PGP SIGNATURE-----\nabc\n-----END PGP SIGNATURE-----\n"
        self.assertEqual(r.annotation_body(msg), "Notes")

    def test_each_mismatch_is_refused(self):
        cases = {
            "not a release tag": ("v1.2", annotated(), [draft()], V),
            "Cargo.toml says": ("v1.2.3", annotated(), [draft()], "1.2.4"),
            "lightweight": ("v1.2.3", r.Tag("v1.2.3", False, SHA, ""), [draft()], V),
            "annotation is empty": ("v1.2.3", annotated("  \n"), [draft()], V),
            "no draft": ("v1.2.3", annotated(), [draft("v1.2.2")], V),
            "2 Releases": ("v1.2.3", annotated(), [draft(), draft()], V),
            "already published": ("v1.2.3", annotated(), [draft(published=True)], V),
            "built from": ("v1.2.3", annotated(commit=OTHER), [draft()], V),
            "holds": ("v1.2.3", annotated(), [draft(assets=[asset("SHA256SUMS")])], V),
            "not all uploaded": (
                "v1.2.3", annotated(),
                [draft(assets=[asset(n, state="new") for n in r.expected_assets(V)])], V,
            ),
        }  # fmt: skip
        for message, args in cases.items():
            with self.subTest(message), self.assertRaisesRegex(r.ReleaseError, message):
                r.plan_publish(*args)

    def test_tags_are_read_from_the_api(self):
        gh = FakeGh({
            "git/ref/tags/v1.2.3": {"object": {"type": "tag", "sha": "t" * 40}},
            f"git/tags/{'t' * 40}": {"object": {"type": "commit", "sha": SHA}, "message": "Initial release\n"},
            "git/ref/tags/v1.2.2": {"object": {"type": "commit", "sha": OTHER}},
        })  # fmt: skip
        self.assertEqual(r.fetch_tag(gh, "v1.2.3"), r.Tag("v1.2.3", True, SHA, "Initial release\n"))
        self.assertEqual(r.fetch_tag(gh, "v1.2.2"), r.Tag("v1.2.2", False, OTHER, ""))

    def test_a_download_is_held_to_the_stated_digest(self):
        body = b"archive bytes"
        good = "sha256:" + hashlib.sha256(body).hexdigest()
        gh = FakeGh({}, {1: body})
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "a"
            self.assertEqual(r.fetch_asset(gh, asset("a", digest=good), dest), good[7:])
            for bad in (None, "sha256:" + "0" * 64, "md5:x"):
                with self.subTest(bad), self.assertRaises(r.ReleaseError):
                    r.fetch_asset(gh, asset("a", digest=bad), dest)


class Image(unittest.TestCase):
    def index(self, archs: list[str]) -> str:
        return json.dumps({"manifests": [
            {"digest": f"sha256:{a[0] * 64}", "platform": {"os": "linux", "architecture": a}} for a in archs
        ]})  # fmt: skip

    def test_the_index_holds_both_platforms_alone(self):
        raw = self.index(["amd64", "arm64"])
        digest = "sha256:" + hashlib.sha256(raw.encode()).hexdigest()
        self.assertEqual(sorted(r.platform_digests(raw, digest)), ["amd64", "arm64"])
        with self.assertRaisesRegex(r.ReleaseError, "read back"):
            r.platform_digests(raw, "sha256:" + "0" * 64)
        for archs in (["amd64"], ["amd64", "arm64", "s390x"]):
            raw = self.index(archs)
            with self.subTest(archs), self.assertRaisesRegex(r.ReleaseError, "holds"):
                r.platform_digests(raw, "sha256:" + hashlib.sha256(raw.encode()).hexdigest())

    def test_a_printed_manifest_matches_with_or_without_a_trailing_newline(self):
        raw = self.index(["amd64", "arm64"])
        digest = "sha256:" + hashlib.sha256(raw.encode()).hexdigest()
        self.assertEqual(sorted(r.platform_digests(raw + "\n", digest)), ["amd64", "arm64"])
        self.assertIn(digest, r.raw_digests(raw))

    def test_both_image_builds_name_the_containerfile(self):
        # Docker looks for `Dockerfile` unless told; the staged file is `Containerfile`.
        text = Path(r.__file__).read_text()
        for step in ("def step_image(", "def step_push("):
            body = text[text.index(step):].split("\ndef ", 1)[0]
            with self.subTest(step):
                self.assertIn('"-f", str(Path(ctx) / "Containerfile")', body)

    def test_the_digest_from_the_environment_is_validated(self):
        self.assertIsNone(r.digest_from_env({}))
        good = "sha256:" + "f" * 64
        self.assertEqual(r.digest_from_env({"CONTAINER_DIGEST": good}), good)
        with self.assertRaises(r.ReleaseError):
            r.digest_from_env({"CONTAINER_DIGEST": "latest; rm -rf /"})


def run_lines(text: str) -> list[str]:
    """Every `run:` value of a workflow, each on one line here."""
    return [m.group(1).strip() for m in re.finditer(r"^\s*(?:- )?run: (.*)$", text, re.M)]


class Workflows(unittest.TestCase):
    def test_there_are_two_workflows_and_no_ci_on_push(self):
        self.assertEqual(sorted(p.name for p in WORKFLOWS.iterdir()), ["release-build.yml", "release-publish.yml"])
        build = (WORKFLOWS / "release-build.yml").read_text()
        self.assertRegex(build, r"(?m)^on:\n  workflow_dispatch:")
        publish = (WORKFLOWS / "release-publish.yml").read_text()
        self.assertRegex(publish, r'(?m)^on:\n  push:\n    tags:\n      - "v\*"$')

    def test_every_step_is_one_line_of_the_script(self):
        parser = r.build_parser()
        for path in sorted(WORKFLOWS.glob("*.yml")):
            text = path.read_text()
            self.assertNotRegex(text, r"(?m)^\s*(?:- )?run: [|>]", f"{path.name}: a multi-line run step")
            for line in run_lines(text):
                with self.subTest(workflow=path.name, line=line):
                    self.assertNotIn("${{", line, "an expression interpolated into a shell line")
                    if line in r.RUNNER_SETUP:
                        continue
                    argv = shlex.split(line)
                    self.assertEqual(argv[:2], ["python3", "release/release.py"])
                    with redirect_stderr(io.StringIO()):
                        parser.parse_args(argv[2:])

    def test_every_action_is_pinned_by_commit(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            for m in re.finditer(r"uses: (\S+)", path.read_text()):
                with self.subTest(workflow=path.name, action=m.group(1)):
                    self.assertRegex(m.group(1), r"@[0-9a-f]{40}$")

    def test_each_target_is_built_and_fetched(self):
        build = run_lines((WORKFLOWS / "release-build.yml").read_text())
        publish = run_lines((WORKFLOWS / "release-publish.yml").read_text())
        for t in r.TARGETS:
            for step in ("build", "archive", "smoke"):
                self.assertIn(f"python3 release/release.py {step} --target={t}", build)
            self.assertIn(f"python3 release/release.py fetch --target={t}", publish)


if __name__ == "__main__":
    unittest.main()

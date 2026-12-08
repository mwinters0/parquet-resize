#!/usr/bin/env python3
"""The release: each target's binary built in the pinned Debian image, its archive, the smoke
runs, the checksums, the draft Release, the container image and the publication
(docs/spec.md, "Building and shipping"). Ported from pgdt's `release.py`, `release_ci.py` and
`release_container.py`, for two targets that CI builds natively. Standard library only.

**Build first, tag second.** A dispatched workflow (`.github/workflows/release-build.yml`)
builds one pushed commit for each target, each on a runner of its architecture, runs the suite
on both, and leaves a draft Release `v<version>` holding the two archives and `SHA256SUMS`.
The maintainer then pushes an annotated tag on that commit, whose message is the Release body,
and the tag's workflow (`release-publish.yml`) assembles the container image from the draft's
archives, runs it on each architecture, tags it and publishes the draft. A pushed tag is a
`releases.atom` entry at once, carrying the annotation, so nothing is announced before its
binaries exist. Rejected: a build the tag triggers (a release announced while building, and a
failed build an announced tag nobody can retract).

**A draft is matched by tag**: the build creates it as `v<Cargo.toml's version>`, and the
publication finds it by the tag's name, then checks it was built from the tag's commit and
holds exactly this script's assets. The tag must be annotated with a non-empty message.

**The workflows hold no logic**: each `run:` step is one line calling this script (but the one
that lifts AppArmor's user-namespace restriction for the suite), which `test_release.py` holds
them to. Inputs arrive as environment (`INPUT_REF`, `GITHUB_REF_NAME`, `CONTAINER_DIGEST`),
never interpolated into a shell line, and are validated here.

**The image is assembled from the archives, never built from source**, so its binaries are the
release's byte for byte, which `image-smoke` checks: `release/container/Containerfile` only
copies each architecture's archive onto distroless, so one runner builds both platforms without
emulating either. It is pushed untagged by digest, run on each architecture, and only then
tagged `<version>`, `<major>.<minor>` and `latest`; the publication comes last.

Usage (the container engine is `CONTAINER`, default `podman`; CI sets `docker`):

    python3 release/release.py build [--target T]       # dist/<stem>/parquet-resize, built in the pinned image
    python3 release/release.py archive [--target T]     # dist/<stem>.tar.xz
    python3 release/release.py smoke [--target T]       # the archive's binary, run in the pinned Debian
    python3 release/release.py checksums [--target T]…  # dist/SHA256SUMS over the archives (every target's by default)
    python3 release/release.py suite                    # this script's tests, fmt, clippy, rustdoc, nextest
    python3 release/release.py image                    # this host's archive as the local image
    python3 release/release.py image-smoke              # the local image, or CONTAINER_DIGEST's, on this host
    python3 release/release.py preflight                # INPUT_REF is HEAD; no Release carries the version yet
    python3 release/release.py draft                    # a draft Release v<version> of dist/'s assets
    python3 release/release.py fetch --target T         # GITHUB_REF_NAME's draft, checked; T's archive into dist/
    python3 release/release.py push                     # both archives as an image index, pushed untagged
    python3 release/release.py tag-image                # CONTAINER_DIGEST under the release's tags
    python3 release/release.py publish                  # GITHUB_REF_NAME's draft, published

The target defaults to this host's: a binary is built and run only where it runs natively.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

REPO = Path(__file__).resolve().parent.parent
DIST = REPO / "dist"
BUILD_FILE = REPO / "release" / "Containerfile"
IMAGE_FILE = REPO / "release" / "container" / "Containerfile"
CHECKSUMS = "SHA256SUMS"
NAME = "parquet-resize"
#: Each release target and the Docker architecture it runs on.
TARGETS: dict[str, str] = {
    "x86_64-unknown-linux-gnu": "amd64",
    "aarch64-unknown-linux-gnu": "arm64",
}
MACHINES = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}
#: Where the binary sits in the image, which `image-smoke` copies out and hashes.
IMAGE_BINARY = f"/usr/local/bin/{NAME}"
REGISTRY = "ghcr.io"
#: The local image `image` builds and `image-smoke` runs without a digest.
LOCAL_IMAGE = f"{NAME}-container"
#: The builder `push` creates: Docker's own driver builds no multi-platform image without the
#: containerd store. Its BuildKit is pinned by digest, as an action is.
BUILDER = f"{NAME}-container"
BUILDKIT = "moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c"
#: What a draft's body says until its publication replaces it with the tag's annotation.
DRAFT_BODY = "Draft. The release text is the tag's annotation, set when the tag is pushed."
#: Debian's codenames and the release numbers distroless names its images by, so the runtime
#: image is held to the Debian release the binaries are built on.
DEBIAN_RELEASES = {"bookworm": "12", "trixie": "13", "forky": "14"}
#: The one `run:` line of a workflow that is not this script's: the full-disk tests mount a
#: tmpfs in an unprivileged user namespace, which Ubuntu's AppArmor forbids by default.
RUNNER_SETUP = ("sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0",)

SHA_RE = re.compile(r"^[0-9a-f]{40}$")
DIGEST_RE = re.compile(r"^sha256:([0-9a-f]{64})$")
TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+)$")
SIGNATURE_RE = re.compile(r"\n?-----BEGIN (?:PGP|SSH|SIGNED) [A-Z ]*-----.*\Z", re.DOTALL)
REPO_RE = re.compile(r"^[\w.-]+/[\w.-]+$")


class ReleaseError(Exception):
    """A refusal: the message says what is wrong, and nothing after it ran."""


# --- names and pins --------------------------------------------------------


def cargo_version(repo: Path = REPO) -> str:
    """`[package] version` from Cargo.toml."""
    m = re.search(r'^\[package\]\n(?:[^\[\n].*\n|\n)*?version = "([^"]+)"', (repo / "Cargo.toml").read_text(), re.M)
    if not m:
        raise ReleaseError("Cargo.toml has no [package] version")
    return m.group(1)


def source_url(repo: Path = REPO) -> str:
    """Cargo.toml's `repository`, which the image's labels name."""
    m = re.search(r'^repository = "([^"]+)"', (repo / "Cargo.toml").read_text(), re.M)
    if not m:
        raise ReleaseError("Cargo.toml names no repository")
    return m.group(1)


def rust_version(repo: Path = REPO) -> str:
    """The Rust `mise.toml` pins, which the build image installs."""
    m = re.search(r'^rust = \{ version = "([^"]+)"', (repo / "mise.toml").read_text(), re.M)
    if not m:
        raise ReleaseError("mise.toml pins no rust version")
    return m.group(1)


def arg_default(containerfile: str, name: str) -> str:
    m = re.search(rf"^ARG {name}=(\S+)$", containerfile, re.M)
    if not m:
        raise ReleaseError(f"no `ARG {name}=` in the Containerfile")
    return m.group(1)


def check_bases(build_file: str, image_file: str) -> None:
    """The runtime image on the Debian release the binaries are built on, so its glibc is the
    one they link against."""
    debian = arg_default(build_file, "DEBIAN")
    distroless = arg_default(image_file, "DISTROLESS")
    m = re.match(r"^(?:docker\.io/library/)?debian:([a-z]+)(?:-slim)?@sha256:[0-9a-f]{64}$", debian)
    if not m or m.group(1) not in DEBIAN_RELEASES:
        raise ReleaseError(f"{debian} is not a digest-pinned debian:<known codename>")
    d = re.match(r"^gcr\.io/distroless/cc-debian(\d+)@sha256:[0-9a-f]{64}$", distroless)
    if not d:
        raise ReleaseError(f"{distroless} is not a digest-pinned gcr.io/distroless/cc-debian<N>")
    if d.group(1) != DEBIAN_RELEASES[m.group(1)]:
        raise ReleaseError(f"the image runs on Debian {d.group(1)}, but the binaries are built on {m.group(1)}")


def tag_of(version: str) -> str:
    return f"v{version}"


def stem_of(version: str, target: str) -> str:
    """An archive's name without its extension, and its top-level directory."""
    return f"{NAME}-{tag_of(version)}-{target}"


def archive_name(version: str, target: str) -> str:
    return f"{stem_of(version, target)}.tar.xz"


def expected_assets(version: str) -> list[str]:
    """What a release holds: each target's archive, and the checksums."""
    return sorted(archive_name(version, t) for t in TARGETS) + [CHECKSUMS]


def image_name(repo: str) -> str:
    """The package's name: GHCR takes only lower case."""
    return f"{REGISTRY}/{repo.lower()}"


def release_tags(version: str) -> list[str]:
    """The exact version, its `<major>.<minor>` and `latest`."""
    major, minor, _patch = version.split(".")
    return [version, f"{major}.{minor}", "latest"]


def platforms() -> str:
    return ",".join(f"linux/{a}" for a in TARGETS.values())


def host_target(machine: str | None = None) -> str:
    machine = machine or platform.machine()
    arch = MACHINES.get(machine)
    if arch is None:
        raise ReleaseError(f"no release target runs on {machine}")
    return next(t for t, a in TARGETS.items() if a == arch)


def native(target: str | None, machine: str | None = None) -> str:
    """`target`, refused unless this host runs it: every build and run here is native."""
    host = host_target(machine)
    if target is not None and target != host:
        raise ReleaseError(f"{target} is built and run on its own architecture, not on this {host} host")
    return host


def container() -> list[str]:
    return shlex.split(os.environ.get("CONTAINER", "podman"))


# --- processes and git -----------------------------------------------------


def run(argv: Sequence[str], *, cwd: Path = REPO, env: Mapping[str, str] | None = None, input: str | None = None) -> str:
    """`argv`'s stdout, echoing the command to stderr; refused on a non-zero exit."""
    print(f"$ {shlex.join(argv)}", file=sys.stderr, flush=True)
    done = subprocess.run(list(argv), cwd=cwd, env=env, input=input, stdout=subprocess.PIPE, text=True)
    if done.returncode != 0:
        raise ReleaseError(f"`{shlex.join(argv)}` exited {done.returncode}")
    return done.stdout


def git(*args: str, repo: Path = REPO) -> str:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout


def head_commit(repo: Path = REPO) -> str:
    return git("rev-parse", "HEAD", repo=repo).strip()


def commit_time(repo: Path = REPO) -> int:
    return int(git("log", "-1", "--format=%ct", "HEAD", repo=repo))


def check_ref(ref: str | None, head: str) -> str:
    """`ref`, the commit a build was dispatched for: a full commit id, and the one checked out.
    A branch or an abbreviation names something that moves."""
    if not ref or not SHA_RE.match(ref):
        raise ReleaseError(f"the ref must be a full 40-hex commit id, not {ref!r}")
    if ref != head:
        raise ReleaseError(f"the checkout is {head}, not the requested {ref}")
    return ref


# --- the build and the archive ---------------------------------------------


def step_build(target: str | None, dist: Path = DIST) -> int:
    """The target's binary, built by release/Containerfile's `binary` stage, into an emptied
    `dist/<stem>/`."""
    target = native(target)
    version = cargo_version()
    check_bases(BUILD_FILE.read_text(), IMAGE_FILE.read_text())
    if dist.exists():
        shutil.rmtree(dist)
    out = dist / stem_of(version, target)
    out.mkdir(parents=True)
    run([*container(), "build", "-f", str(BUILD_FILE.relative_to(REPO)),
         "--build-arg", f"RUST_VERSION={rust_version()}", "--build-arg", f"TARGET={target}",
         "--target", "binary", "--output", f"type=local,dest={out}", "."])  # fmt: skip
    binary = out / NAME
    if not binary.is_file():
        raise ReleaseError(f"the build left no {binary}")
    binary.chmod(0o755)
    print(f"{target}: {binary} ({binary.stat().st_size} bytes)", flush=True)
    return 0


@dataclass(frozen=True)
class Member:
    """One file of an archive: its name under the top-level directory, its source, its mode."""

    name: str
    source: Path
    mode: int


MEMBER_NAMES = ("LICENSE", NAME)


def write_archive(dest: Path, stem: str, files: Sequence[Member], mtime: int) -> None:
    """A `.tar.xz` holding `stem/` and each file under it, deterministic: a fixed order, root's
    ownership and one timestamp."""

    def entry(name: str, mode: int, kind: bytes = tarfile.REGTYPE, size: int = 0) -> tarfile.TarInfo:
        info = tarfile.TarInfo(name)
        info.type, info.mode, info.size, info.mtime = kind, mode, size, mtime
        info.uid = info.gid = 0
        info.uname = info.gname = "root"
        return info

    with tarfile.open(dest, "w:xz", format=tarfile.PAX_FORMAT) as tar:
        tar.addfile(entry(stem, 0o755, tarfile.DIRTYPE))
        for m in sorted(files, key=lambda m: m.name):
            with m.source.open("rb") as f:
                tar.addfile(entry(f"{stem}/{m.name}", m.mode, size=m.source.stat().st_size), f)


def check_layout(names: Sequence[str], stem: str) -> None:
    """Refuse an archive that is not one top-level directory holding exactly an archive's files."""
    want = {stem, *(f"{stem}/{n}" for n in MEMBER_NAMES)}
    if set(names) != want:
        extra, missing = sorted(set(names) - want), sorted(want - set(names))
        raise ReleaseError(f"the archive's members are not {stem}/'s: extra {extra}, missing {missing}")


def step_archive(target: str | None, dist: Path = DIST, repo: Path = REPO) -> int:
    """`dist/<stem>.tar.xz` from `build`'s binary and the licence, at the commit's time. The
    licence is also copied beside the binary, so `dist/<stem>/` is the archive unpacked."""
    target = target or host_target()
    version = cargo_version(repo)
    stem = stem_of(version, target)
    out = dist / stem
    if not (out / NAME).is_file():
        raise ReleaseError(f"{out / NAME} is missing: build {target} first")
    shutil.copy(repo / "LICENSE", out / "LICENSE")
    files = [Member("LICENSE", out / "LICENSE", 0o644), Member(NAME, out / NAME, 0o755)]
    dest = dist / archive_name(version, target)
    write_archive(dest, stem, files, commit_time(repo))
    print(f"{target}: {dest} ({dest.stat().st_size} bytes)", flush=True)
    return 0


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def checksum_lines(digests: Mapping[str, str]) -> str:
    """`sha256sum`'s format, one line a file in name order."""
    return "".join(f"{digests[name]}  {name}\n" for name in sorted(digests))


def step_checksums(targets: Sequence[str], dist: Path = DIST, version: str | None = None) -> int:
    """`SHA256SUMS` over the targets' archives, refusing a `dist/` holding any other: a stray one
    would be checksummed and shipped."""
    version = version or cargo_version()
    archives = sorted(p.name for p in dist.glob("*.tar.xz"))
    want = sorted(archive_name(version, t) for t in targets)
    if archives != want:
        raise ReleaseError(f"{dist} holds {archives}, not the release's archives {want}")
    (dist / CHECKSUMS).write_text(checksum_lines({n: sha256_of(dist / n) for n in archives}))
    print((dist / CHECKSUMS).read_text(), end="", flush=True)
    return 0


def check_version_line(output: str, version: str) -> None:
    first = output.splitlines()[0] if output.strip() else ""
    if first != f"{NAME} {version}":
        raise ReleaseError(f"--version says {first!r}, not {NAME} {version}")


def step_smoke(target: str | None, dist: Path = DIST) -> int:
    """The target's archive, unpacked and its binary run in a fresh container of the pinned
    Debian image, as the invoking user: the bytes that ship, on the glibc they are built
    against. `label=disable`: under SELinux a container may not map a file of the host's home
    executable."""
    target = native(target)
    version = cargo_version()
    archive, stem = dist / archive_name(version, target), stem_of(version, target)
    debian = arg_default(BUILD_FILE.read_text(), "DEBIAN")
    # Beside the archive, not in /tmp: the runtime mounts it from its own namespace, and a
    # shell's /tmp may be private.
    with tarfile.open(archive) as tar, tempfile.TemporaryDirectory(prefix="smoke-", dir=dist) as tmp:
        check_layout(tar.getnames(), stem)
        tar.extractall(tmp, filter="data")
        out = run([*container(), "run", "--rm", "--network", "none", "--security-opt", "label=disable",
                   "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{Path(tmp) / stem}:/opt/bin:ro",
                   debian, f"/opt/bin/{NAME}", "--version"])  # fmt: skip
    check_version_line(out, version)
    print(f"{target}: {archive.name} ran in {debian}", flush=True)
    return 0


def step_suite(repo: Path = REPO) -> int:
    """What a release must pass: this script's tests, then fmt, clippy and rustdoc with warnings
    denied, and the Rust suite."""
    run([sys.executable, "-m", "unittest", "discover", "-s", "release", "-t", "release"], cwd=repo)
    run(["cargo", "fmt", "--check"], cwd=repo)
    run(["cargo", "clippy", "--all-targets", "--locked", "--", "-D", "warnings"], cwd=repo)
    run(["cargo", "doc", "--no-deps", "--locked"], cwd=repo, env={**os.environ, "RUSTDOCFLAGS": "-D warnings"})
    run(["cargo", "nextest", "run", "--locked"], cwd=repo)
    return 0


# --- GitHub ----------------------------------------------------------------


def flatten_pages(data: Any) -> list[dict]:
    """`gh api --paginate --slurp`'s output, an array of pages, as one list."""
    if isinstance(data, list) and all(isinstance(p, list) for p in data):
        return [item for page in data for item in page]
    if isinstance(data, list):
        return data
    raise ReleaseError(f"expected a list of releases from the API, got {type(data).__name__}")


class Gh:
    """The GitHub API as the `gh` CLI reaches it with the token it is given, for one
    repository. Tests stand a fake in its place."""

    def __init__(self, repo: str):
        self.repo = repo

    def api(self, path: str, *, method: str = "GET", payload: Any = None, paginate: bool = False) -> Any:
        argv = ["gh", "api", "-X", method, f"repos/{self.repo}/{path}"]
        if paginate:
            argv += ["--paginate", "--slurp"]
        if payload is not None:
            argv += ["--input", "-"]
        done = subprocess.run(argv, capture_output=True, text=True,
                              input=json.dumps(payload) if payload is not None else None)  # fmt: skip
        if done.returncode != 0:
            raise ReleaseError(f"`{shlex.join(argv)}` failed:\n{done.stderr}")
        return json.loads(done.stdout) if done.stdout.strip() else None

    def releases(self) -> list[dict]:
        """Every release, drafts included (a draft is visible to a token with push access)."""
        return flatten_pages(self.api("releases", paginate=True))

    def create_draft(self, tag: str, sha: str, files: Sequence[Path]) -> None:
        run(["gh", "release", "create", tag, *map(str, files), "--repo", self.repo,
             "--draft", "--target", sha, "--title", tag, "--notes", DRAFT_BODY])  # fmt: skip

    def download_asset(self, asset_id: int, dest: Path) -> None:
        """An asset's bytes by its id, which reaches a draft's, as no download URL does."""
        argv = ["gh", "api", "-H", "Accept: application/octet-stream", f"repos/{self.repo}/releases/assets/{asset_id}"]
        with dest.open("wb") as f:
            done = subprocess.run(argv, stdout=f, stderr=subprocess.PIPE)
        if done.returncode != 0:
            raise ReleaseError(f"`{shlex.join(argv)}` failed:\n{done.stderr.decode(errors='replace')}")


def repo_from_env(env: Mapping[str, str]) -> str:
    repo = env.get("GITHUB_REPOSITORY", "")
    if not REPO_RE.match(repo):
        raise ReleaseError(f"GITHUB_REPOSITORY is {repo!r}, not owner/name")
    return repo


# --- the draft -------------------------------------------------------------


def plan_draft(version: str, releases: Sequence[dict]) -> str:
    """The tag the draft is created under, refused where any Release, draft or published,
    already carries it: a release is never repaired in place, and a stale draft is the
    maintainer's to delete."""
    tag = tag_of(version)
    held = [r for r in releases if r.get("tag_name") == tag]
    if held:
        state = "a draft" if held[0].get("draft") else "published"
        raise ReleaseError(f"{tag} already has a Release ({state}); delete a stale draft by hand, or release the next version")
    return tag


def draft_files(version: str, dist: Path = DIST) -> list[Path]:
    files = [dist / name for name in expected_assets(version)]
    missing = [f.name for f in files if not f.is_file()]
    if missing:
        raise ReleaseError(f"{dist} lacks {missing}: download the archives and checksum them first")
    return files


def step_preflight(gh: Gh, ref: str | None) -> int:
    version = cargo_version()
    check_ref(ref, head_commit())
    check_bases(BUILD_FILE.read_text(), IMAGE_FILE.read_text())
    tag = plan_draft(version, gh.releases())
    print(f"{ref}: {tag} is free", flush=True)
    return 0


def step_draft(gh: Gh, ref: str | None, dist: Path = DIST) -> int:
    version = cargo_version()
    sha = check_ref(ref, head_commit())
    tag = plan_draft(version, gh.releases())
    gh.create_draft(tag, sha, draft_files(version, dist))
    print(f"{tag}: a draft of {sha}", flush=True)
    return 0


# --- the publication -------------------------------------------------------


@dataclass(frozen=True)
class Tag:
    """What the API says of a pushed tag."""

    name: str
    annotated: bool
    commit: str
    message: str


def fetch_tag(gh: Gh, name: str) -> Tag:
    ref = gh.api(f"git/ref/tags/{name}")["object"]
    if ref["type"] == "commit":
        return Tag(name, False, ref["sha"], "")
    if ref["type"] != "tag":
        raise ReleaseError(f"{name} points at a {ref['type']}, not a commit or an annotated tag")
    tag = gh.api(f"git/tags/{ref['sha']}")
    if tag["object"]["type"] != "commit":
        raise ReleaseError(f"{name} is an annotated tag of a {tag['object']['type']}, not of a commit")
    return Tag(name, True, tag["object"]["sha"], tag["message"])


def annotation_body(message: str) -> str:
    """The Release body: a tag's message without a trailing signature block."""
    return SIGNATURE_RE.sub("", message).strip()


@dataclass(frozen=True)
class Publication:
    release: dict
    body: str


def plan_publish(name: str, tag: Tag, releases: Sequence[dict], version: str) -> Publication:
    """The draft `name`'s tag publishes, or the reason it must not: a name not
    `v<major>.<minor>.<patch>` or not `v` + the checkout's version, an unannotated tag or an
    empty annotation, no draft or several, a draft already published, one built from another
    commit, or one not holding exactly this version's uploaded assets. A published release is
    immutable, so each is checked before the one irreversible call."""
    m = TAG_RE.match(name)
    if not m:
        raise ReleaseError(f"{name!r} is not a release tag: v<major>.<minor>.<patch>")
    if m.group(1) != version:
        raise ReleaseError(f"the tag is {name}, but its commit's Cargo.toml says {version}")
    if not tag.annotated:
        raise ReleaseError(f"{name} is a lightweight tag; the release text is an annotated tag's message")
    body = annotation_body(tag.message)
    if not body:
        raise ReleaseError(f"{name}'s annotation is empty: it is the Release's text")
    held = [r for r in releases if r.get("tag_name") == name]
    if not held:
        raise ReleaseError(f"no draft Release is named {name}: run release-build for this version first")
    if len(held) > 1:
        raise ReleaseError(f"{len(held)} Releases are named {name}")
    draft = held[0]
    if not draft.get("draft"):
        raise ReleaseError(f"{name} is already published")
    built = draft.get("target_commitish", "")
    if not SHA_RE.match(built) or built != tag.commit:
        raise ReleaseError(f"the draft {name} was built from {built!r}, but the tag names {tag.commit}")
    assets = {a["name"]: a.get("state") for a in draft.get("assets", [])}
    want = expected_assets(version)
    if sorted(assets) != sorted(want):
        raise ReleaseError(f"the draft {name} holds {sorted(assets)}, not {sorted(want)}")
    pending = sorted(n for n, state in assets.items() if state != "uploaded")
    if pending:
        raise ReleaseError(f"the draft {name}'s assets are not all uploaded: {pending}")
    return Publication(draft, body)


def fetch_asset(gh: Gh, asset: dict, dest: Path) -> str:
    """`asset` downloaded to `dest` and held to the digest the API states for it."""
    gh.download_asset(asset["id"], dest)
    got = sha256_of(dest)
    stated = asset.get("digest")
    if not stated:
        raise ReleaseError(f"the API states no digest for {asset['name']}")
    m = DIGEST_RE.match(stated)
    if not m or m.group(1) != got:
        raise ReleaseError(f"{asset['name']} downloaded as sha256:{got}, not the {stated} the API states")
    return got


def step_fetch(gh: Gh, name: str | None, target: str, dist: Path = DIST) -> int:
    """`target`'s archive from the draft `name`'s tag would publish, checked as the publication
    checks it, into `dist/`: the bytes that ship, for the image."""
    if not name:
        raise ReleaseError("GITHUB_REF_NAME names no tag")
    plan = plan_publish(name, fetch_tag(gh, name), gh.releases(), cargo_version())
    want = archive_name(cargo_version(), target)
    asset = next(a for a in plan.release["assets"] if a["name"] == want)
    dist.mkdir(parents=True, exist_ok=True)
    fetch_asset(gh, asset, dist / want)
    print(f"{name}: {dist / want}", flush=True)
    return 0


def step_publish(gh: Gh, name: str | None) -> int:
    if not name:
        raise ReleaseError("GITHUB_REF_NAME names no tag")
    plan = plan_publish(name, fetch_tag(gh, name), gh.releases(), cargo_version())
    gh.api(f"releases/{plan.release['id']}", method="PATCH", payload={"draft": False, "body": plan.body})
    print(f"{name}: published", flush=True)
    return 0


# --- the image -------------------------------------------------------------


def stage_context(dist: Path, version: str, dest: Path, mtime: int, targets: Sequence[str]) -> dict[str, str]:
    """`dest` made the image's build context: the Containerfile, and each target's archive
    unpacked under its architecture, every file at `mtime`. Returns each architecture's
    binary's SHA-256."""
    check_bases(BUILD_FILE.read_text(), IMAGE_FILE.read_text())
    shutil.copy(IMAGE_FILE, dest / "Containerfile")
    os.utime(dest / "Containerfile", (mtime, mtime))
    digests = {}
    for target in targets:
        arch, stem = TARGETS[target], stem_of(version, target)
        archive = dist / archive_name(version, target)
        if not archive.is_file():
            raise ReleaseError(f"{archive} is missing: the image is built from the archives")
        with tarfile.open(archive) as tar:
            check_layout(tar.getnames(), stem)
            tar.extractall(dest / "unpacked", filter="data")
        (dest / "unpacked" / stem).rename(dest / arch)
        for f in (dest / arch).iterdir():
            os.utime(f, (mtime, mtime))
        os.utime(dest / arch, (mtime, mtime))
        digests[arch] = sha256_of(dest / arch / NAME)
    (dest / "unpacked").rmdir()
    return digests


def build_args(version: str, revision: str, source: str, mtime: int) -> list[str]:
    values = {"SOURCE_DATE_EPOCH": str(mtime), "VERSION": version, "REVISION": revision, "SOURCE": source}
    return [a for k, v in values.items() for a in ("--build-arg", f"{k}={v}")]


def archive_binary_digest(dist: Path, version: str, target: str) -> str:
    """The SHA-256 of the binary inside `target`'s archive."""
    stem, archive = stem_of(version, target), dist / archive_name(version, target)
    if not archive.is_file():
        raise ReleaseError(f"{archive} is missing: the image's binary is held to it")
    with tarfile.open(archive) as tar:
        check_layout(tar.getnames(), stem)
        f = tar.extractfile(f"{stem}/{NAME}")
        assert f is not None
        return hashlib.sha256(f.read()).hexdigest()


def login(engine: Sequence[str], env: Mapping[str, str]) -> None:
    """The engine logged in to GHCR as the workflow's token, read from stdin."""
    actor, token = env.get("GITHUB_ACTOR", ""), env.get("GH_TOKEN", "")
    if not actor or not token:
        raise ReleaseError("the registry needs GITHUB_ACTOR and GH_TOKEN")
    run([*engine, "login", REGISTRY, "--username", actor, "--password-stdin"], input=token)


def digest_from_env(env: Mapping[str, str]) -> str | None:
    digest = env.get("CONTAINER_DIGEST") or None
    if digest is not None and not DIGEST_RE.match(digest):
        raise ReleaseError(f"CONTAINER_DIGEST is {digest!r}, not sha256:<hex>")
    return digest


def raw_digests(raw: str) -> set[str]:
    """The digests a manifest printed by `imagetools inspect --raw` may have: of the bytes as
    printed, and without one trailing newline, should the printer add one."""
    forms = {raw, raw[:-1] if raw.endswith("\n") else raw}
    return {"sha256:" + hashlib.sha256(f.encode()).hexdigest() for f in forms}


def platform_digests(raw: str, digest: str) -> dict[str, str]:
    """Each platform's manifest digest from an index's raw bytes, held to the index's own
    `digest`, refusing an index of other platforms than the release's."""
    if digest not in raw_digests(raw):
        raise ReleaseError(f"the index read back as {sorted(raw_digests(raw))}, not {digest}")
    manifests = json.loads(raw).get("manifests", [])
    found = {m["platform"]["architecture"]: m["digest"] for m in manifests if m.get("platform", {}).get("os") == "linux"}
    if sorted(found) != sorted(TARGETS.values()) or len(manifests) != len(TARGETS):
        raise ReleaseError(f"the index holds {sorted(found)}, not {sorted(TARGETS.values())} alone")
    return found


def write_outputs(outputs: Mapping[str, str], env: Mapping[str, str]) -> None:
    """Each value as a step output, where a workflow runs this."""
    for k, v in outputs.items():
        print(f"{k}={v}", flush=True)
    if path := env.get("GITHUB_OUTPUT"):
        with open(path, "a") as f:
            f.writelines(f"{k}={v}\n" for k, v in outputs.items())


def step_image(dist: Path = DIST) -> int:
    """This host's archive as the local image `parquet-resize-container:<version>`, which no
    registry sees: the rehearsal's."""
    target = host_target()
    version, mtime = cargo_version(), commit_time()
    with tempfile.TemporaryDirectory(prefix="image-", dir=dist) as ctx:
        stage_context(dist, version, Path(ctx), mtime, [target])
        run([*container(), "build", "-f", str(Path(ctx) / "Containerfile"), "--platform", f"linux/{TARGETS[target]}",
             *build_args(version, head_commit(), source_url(), mtime),
             "--tag", f"{LOCAL_IMAGE}:{version}", ctx])  # fmt: skip
    print(f"{LOCAL_IMAGE}:{version}: linux/{TARGETS[target]}", flush=True)
    return 0


def step_push(env: Mapping[str, str], dist: Path = DIST) -> int:
    """Both platforms, built by a pinned BuildKit from the archives and pushed untagged; the
    index's digest and the image's name as outputs."""
    engine = container()
    if Path(engine[-1]).name != "docker":
        raise ReleaseError(f"push builds with `docker buildx`, not {shlex.join(engine)}")
    repo = repo_from_env(env)
    name, version, mtime = image_name(repo), cargo_version(), commit_time()
    login(engine, env)
    run([*engine, "buildx", "create", "--name", BUILDER, "--driver", "docker-container",
         "--driver-opt", f"image={BUILDKIT}"])  # fmt: skip
    with tempfile.TemporaryDirectory(prefix="image-", dir=dist) as ctx:
        stage_context(dist, version, Path(ctx), mtime, list(TARGETS))
        meta = Path(ctx) / "metadata.json"
        run([*engine, "buildx", "build", "--builder", BUILDER, "-f", str(Path(ctx) / "Containerfile"),
             "--platform", platforms(),
             "--provenance=false", "--sbom=false",
             *build_args(version, head_commit(), f"https://github.com/{repo}", mtime),
             "--output", f"type=image,name={name},push-by-digest=true,name-canonical=true,push=true,rewrite-timestamp=true",
             "--metadata-file", str(meta), ctx])  # fmt: skip
        digest = json.loads(meta.read_text()).get("containerimage.digest", "")
    if not DIGEST_RE.match(digest):
        raise ReleaseError(f"the build reported the digest {digest!r}")
    platform_digests(run([*engine, "buildx", "imagetools", "inspect", "--raw", f"{name}@{digest}"]), digest)
    write_outputs({"name": name, "digest": digest}, env)
    return 0


def step_image_smoke(env: Mapping[str, str], dist: Path = DIST) -> int:
    """This host's platform of the image (the local one, or the pushed index `CONTAINER_DIGEST`
    names) holding its archive's binary byte for byte, and running. distroless has no shell, so
    the binary is copied out of a created container to be hashed."""
    engine = container()
    target, version = host_target(), cargo_version()
    arch = TARGETS[target]
    if digest := digest_from_env(env):
        login(engine, env)
        image = f"{image_name(repo_from_env(env))}@{digest}"
    else:
        image = f"{LOCAL_IMAGE}:{version}"
    want = archive_binary_digest(dist, version, target)
    with tempfile.TemporaryDirectory(prefix="image-smoke-", dir=dist) as tmp:
        cid = run([*engine, "create", "--platform", f"linux/{arch}", image]).strip()
        try:
            run([*engine, "cp", f"{cid}:{IMAGE_BINARY}", str(Path(tmp) / NAME)])
        finally:
            run([*engine, "rm", cid])
        got = sha256_of(Path(tmp) / NAME)
    if got != want:
        raise ReleaseError(f"{image}'s {arch} binary is {got}, not its archive's {want}")
    check_version_line(run([*engine, "run", "--rm", "--network", "none", "--platform", f"linux/{arch}",
                            "--user", f"{os.getuid()}:{os.getgid()}", image, "--version"]), version)  # fmt: skip
    print(f"{arch}: {image} holds the archive's binary and runs", flush=True)
    return 0


def step_tag_image(env: Mapping[str, str]) -> int:
    """The pushed index under the release's tags, each read back and refused unless it is the
    index `CONTAINER_DIGEST` names."""
    engine = container()
    digest = digest_from_env(env)
    if not digest:
        raise ReleaseError("CONTAINER_DIGEST names no pushed index")
    name, version = image_name(repo_from_env(env)), cargo_version()
    login(engine, env)
    tags = release_tags(version)
    run([*engine, "buildx", "imagetools", "create", *(a for t in tags for a in ("--tag", f"{name}:{t}")),
         f"{name}@{digest}"])  # fmt: skip
    for t in tags:
        raw = run([*engine, "buildx", "imagetools", "inspect", "--raw", f"{name}:{t}"])
        if digest not in raw_digests(raw):
            raise ReleaseError(f"{name}:{t} names {sorted(raw_digests(raw))}, not the pushed {digest}")
    print(f"{name}: {', '.join(tags)} name {digest}", flush=True)
    return 0


# --- the command line ------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    """The command line, which the workflows' step lines are tested against."""
    p = argparse.ArgumentParser(prog="release.py", description=(__doc__ or "").split("\n\n")[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter)  # fmt: skip
    sub = p.add_subparsers(dest="cmd", required=True)
    targets = sorted(TARGETS)
    for cmd, help in (("build", "the target's binary, built in the pinned image, into dist/<stem>/"),
                      ("archive", "dist/<stem>.tar.xz from the build"),
                      ("smoke", "the target's archive, run in the pinned Debian image")):  # fmt: skip
        sub.add_parser(cmd, help=help).add_argument("--target", choices=targets, help="default: this host's")
    c = sub.add_parser("checksums", help=f"dist/{CHECKSUMS} over the archives")
    c.add_argument("--target", action="append", choices=targets, help="repeatable; every target's by default")
    sub.add_parser("suite", help="this script's tests, fmt, clippy, rustdoc and nextest")
    sub.add_parser("image", help=f"this host's archive as the local image {LOCAL_IMAGE}:<version>")
    sub.add_parser("image-smoke", help="the local image, or CONTAINER_DIGEST's, run on this host")
    sub.add_parser("preflight", help="INPUT_REF is the checkout, and no Release carries the version")
    sub.add_parser("draft", help="a draft Release of dist/'s assets, from INPUT_REF")
    f = sub.add_parser("fetch", help="the target's archive from GITHUB_REF_NAME's draft, checked, into dist/")
    f.add_argument("--target", required=True, choices=targets)
    sub.add_parser("push", help="dist/'s archives as an image index, pushed untagged; the digest as an output")
    sub.add_parser("tag-image", help="CONTAINER_DIGEST's index under the release's tags")
    sub.add_parser("publish", help="the draft named GITHUB_REF_NAME, published with the tag's annotation")
    return p


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] = os.environ) -> int:
    args = build_parser().parse_args(argv)
    try:
        match args.cmd:
            case "build":
                return step_build(args.target)
            case "archive":
                return step_archive(args.target)
            case "smoke":
                return step_smoke(args.target)
            case "checksums":
                return step_checksums(args.target or sorted(TARGETS))
            case "suite":
                return step_suite()
            case "image":
                return step_image()
            case "image-smoke":
                return step_image_smoke(env)
            case "push":
                return step_push(env)
            case "tag-image":
                return step_tag_image(env)
        gh = Gh(repo_from_env(env))
        match args.cmd:
            case "preflight":
                return step_preflight(gh, env.get("INPUT_REF"))
            case "draft":
                return step_draft(gh, env.get("INPUT_REF"))
            case "fetch":
                return step_fetch(gh, env.get("GITHUB_REF_NAME"), args.target)
            case _:
                return step_publish(gh, env.get("GITHUB_REF_NAME"))
    except ReleaseError as e:
        print(f"release.py: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

---
name: release
description: Prepare a parquet-resize release on the maintainer's machine — check the tree, bump the version and commit, rehearse what the release workflows run, draft the notes, and stop with the commands the maintainer runs. Use when the user invokes /release, or asks to cut, prepare or rehearse a release.
---

A release is cut in two hands: **this skill makes at most one commit and a rehearsal; the
maintainer pushes, dispatches the build and pushes the annotated tag; CI builds, tests and
publishes every byte** (`release/release.py`, "Build first, tag second"; `docs/spec.md`,
"Building and shipping"). **Nothing here leaves the machine** (no `git push`, no
`gh workflow run`, no tag), unless the maintainer has told this session to run the release
itself: a draft is visible to anyone with push access, and a tag is a `releases.atom` entry at
once.

## 1. Refuse

Stop, saying which, on any of:

- `git status --porcelain` printing anything but untracked local files (`mise.local.toml`).
- `python3 -m unittest discover -s release -t release` failing.

## 2. Say what is being released

`V` is `[package] version` in `Cargo.toml`. It is released when `git ls-remote --tags origin
refs/tags/v<V>` names a tag, and not otherwise; read it from the remote (a local tag proves
nothing), and a `git ls-remote` that fails is a stop, not an empty answer.

- **`V` unreleased** (the first release, or one whose bump already landed): `V` is the next
  version. Cut it as it stands unless the maintainer asks to move it.
- **`V` released**: show `git log --oneline v<V>..HEAD` and ask which kind of release this is.
  **Pre-1.0 the minor moves at every release (`0.N.x` → `0.(N+1).0`), the patch only for a
  release whose changes are all fixes**; say which commits are not fixes if the maintainer
  picks the patch.

## 3. Bump and commit

Skip when `V` is cut as it stands. Otherwise edit that one `version = "…"` line, then
`cargo check` to move `Cargo.lock`'s entry. `git diff` must show those two files and nothing
else. Then `git add Cargo.toml Cargo.lock` and commit as `Release v<V>`. The rehearsal comes
after the commit, since it reads the manifest's version and the commit's time.

## 4. Rehearse

`mise run release-rehearse`: the suite (the script's tests, fmt, clippy, rustdoc, nextest),
this host's target built in the pinned image, archived and run in the pinned Debian, and the
container image built from that archive and run. It takes a few minutes; run it in the
background and wait for its exit. The other architecture is built only by CI, on its own
runner. A failure is fixed in a commit after the `Release v<V>` one, then rehearsed again.

## 5. Draft the notes

Into `target/release-notes-v<V>.md`, from [`notes-template.md`](notes-template.md), off
`git log v<previous>..HEAD` (the whole history for the first release). **The text is the
maintainer's; the draft is an aid to it.**

- **The opening sentence is the five-second summary**: what a user gets, and that something
  breaks if it does.
- **Sections in the template's order, each left out when empty.**
- **💥 Breaking changes is every change that needs a user to act**: a renamed option, an exit
  code or manifest field changing, anything that makes a caller's script stop working.
- **🚀 Features takes new capabilities; 🔧 Fixes takes fixes and performance.** A commit no
  user can observe (docs, tests, refactors, the release machinery) is left out.
- **An item is one or two short sentences of user-visible effect**, prefixed
  `<kind>(<scope>):`, ending with `( <URL> )`, one
  `https://github.com/mwinters0/parquet-resize/commit/<full SHA>` per commit it covers.

## 6. Stop

`SHA=$(git rev-parse HEAD)` and print, for the maintainer to run:

```sh
git push origin main
gh workflow run release-build -f ref=<SHA>
gh run watch "$(gh run list -w release-build -L1 --json databaseId -q '.[0].databaseId')"
# once the draft exists (gh release view v<V>); the message is the Release body:
git tag -a v<V> <SHA> -F target/release-notes-v<V>.md --cleanup=whitespace
git push origin v<V>
gh run watch "$(gh run list -w release-publish -L1 --json databaseId -q '.[0].databaseId')"
```

**`--cleanup=whitespace` because a Markdown heading is a comment to git**: `git tag`'s default
cleanup strips every line opening with `#`. In the editor instead, use
`git -c core.commentChar=';' tag -a v<V> <SHA>`.

Say that **the tag must be annotated** (the publish workflow refuses a lightweight one, and a
draft built from another commit), that **publishing is final** (a mistake is a new version),
and that **GHCR makes a new package private**: after the first release, while
`gh api users/mwinters0/packages/container/parquet-resize --jq .visibility` says `private` (a
token without `read:packages` reads it as not found), the maintainer makes it public in the
package's settings, once.

A stale draft (a build of a commit that will not be released) blocks the next
`release-build` of that version: delete it with `gh release delete v<V>` first.

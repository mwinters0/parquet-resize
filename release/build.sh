#!/usr/bin/env bash
# release/build.sh: build the release from the checkout, as CI does on a `v*` tag and as
# `mise run release-build` does here (docs/spec.md, "Building and shipping"). Writes:
#   dist/parquet-resize-v<version>-x86_64-unknown-linux-gnu/{parquet-resize,LICENSE}
#   dist/parquet-resize-v<version>-x86_64-unknown-linux-gnu.tar.xz   the GitHub release asset
#   dist/SHA256SUMS                                                  over the archive
# and tags the image $IMAGE:<version> locally. Then it runs the binary in the pinned Debian
# image and the image itself, and checks each prints `parquet-resize <version>`.
#
# The compiler runs in release/Containerfile's pinned Debian image, never on the host.
# Environment: CONTAINER (default podman; docker takes the same flags), IMAGE (default
# ghcr.io/mwinters0/parquet-resize).
set -euo pipefail
REPO=$(realpath "$(dirname "$0")/..")
cd "$REPO"
engine=${CONTAINER:-podman}
target=x86_64-unknown-linux-gnu
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -1)
rust=$(sed -n 's/^rust = { version = "\([^"]*\)".*/\1/p' mise.toml)
debian=$(sed -n 's/^ARG DEBIAN=//p' release/Containerfile)
: "${version:?no version in Cargo.toml}" "${rust:?no rust pin in mise.toml}" "${debian:?no DEBIAN in release/Containerfile}"
image=${IMAGE:-ghcr.io/mwinters0/parquet-resize}:$version
stem=parquet-resize-v$version-$target
dist=$REPO/dist

rm -rf "$dist"
mkdir -p "$dist/$stem"
args=(-f release/Containerfile --build-arg "RUST_VERSION=$rust" --build-arg "VERSION=$version"
      --build-arg "REVISION=$(git rev-parse HEAD)")
"$engine" build "${args[@]}" --target binary --output "type=local,dest=$dist/$stem" .
"$engine" build "${args[@]}" --target image --tag "$image" .
cp LICENSE "$dist/$stem/"

# A deterministic archive: names sorted, owner root, every mtime the commit's.
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$(git log -1 --format=%ct)" \
    -C "$dist" -cJf "$dist/$stem.tar.xz" "$stem"
(cd "$dist" && sha256sum "$stem.tar.xz" > SHA256SUMS)

want="parquet-resize $version"
# label=disable: under SELinux, a container may not map a file of the host's home executable, and
# the binary dies with SIGSEGV before main.
got=$("$engine" run --rm --network none --security-opt label=disable -v "$dist/$stem:/opt/bin:ro" \
    "$debian" /opt/bin/parquet-resize --version)
[[ $got == "$want" ]] || { echo "build.sh: the binary in $debian printed '$got', not '$want'" >&2; exit 1; }
got=$("$engine" run --rm --network none "$image" --version)
[[ $got == "$want" ]] || { echo "build.sh: $image printed '$got', not '$want'" >&2; exit 1; }

floor=$(command -v objdump >/dev/null && objdump -T "$dist/$stem/parquet-resize" \
    | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1 || true)
echo "build.sh: $dist/$stem.tar.xz ($(stat -c %s "$dist/$stem.tar.xz") bytes)" \
     "${floor:+needs $floor;} image $image" >&2
cat "$dist/SHA256SUMS"

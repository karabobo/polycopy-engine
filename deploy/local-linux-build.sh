#!/usr/bin/env bash
# Build the release binaries locally for the production host (Linux x86_64,
# glibc >= 2.35) and verify them. Nothing here touches any server, installs a
# service, or can submit an order; uploading is a separate, owner-authorized
# step.
#
# Needs: rustup target x86_64-unknown-linux-gnu, zig, cargo-zigbuild and
# llvm-objdump (brew install zig cargo-zigbuild llvm).
#
# The build tree is a `git archive` of the selected commit, exactly like the
# server-side script, so the binaries contain only that commit's sources and
# POLYCOPY_RELEASE_COMMIT is its full hash.
set -Eeuo pipefail

if [[ "${1:-}" == "--help" ]]; then
    echo "Usage: deploy/local-linux-build.sh [git-commit] [output-dir]"
    exit 0
fi
if [[ -n "$(git status --porcelain)" ]]; then
    echo "refusing to build a dirty worktree" >&2
    exit 2
fi

commit="$(git rev-parse --verify "${1:-HEAD}^{commit}")"
out="${2:-$PWD/../polycopy-linux-build/$commit}"
glibc_floor="2.35"
target="x86_64-unknown-linux-gnu"
objdump="${LLVM_OBJDUMP:-$(command -v llvm-objdump || echo /opt/homebrew/opt/llvm@22/bin/llvm-objdump)}"
bins=(copy_persistent copy_config_apply persistent_control funding_control
      ops_panel copy_run ghost_verify ghost_drift_report canary_probe lock_probe
      ingest_observe ingest_latency_report book_sampler)

src="$(mktemp -d)"
trap 'rm -rf "$src"' EXIT
git archive --format=tar "$commit" | tar -x -C "$src"

mkdir -p "$out"
(
    cd "$src"
    export POLYCOPY_RELEASE_COMMIT="$commit"
    export CARGO_TARGET_DIR="$out/target"
    cargo zigbuild --release --all-features --locked --target "$target.$glibc_floor"
)

rel="$out/target/$target/release"
manifest="$out/SHA256SUMS"
: > "$manifest"
for bin in "${bins[@]}"; do
    path="$rel/$bin"
    test -x "$path" || { echo "missing binary: $bin" >&2; exit 3; }
    desc="$(file -b "$path")"
    case "$desc" in
        *"ELF 64-bit LSB"*"x86-64"*) ;;
        *) echo "$bin is not a Linux x86-64 ELF: $desc" >&2; exit 4 ;;
    esac
    # The newest glibc symbol version the binary needs must not exceed the floor.
    newest="$("$objdump" -T "$path" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -uV | tail -1)"
    if [[ -n "$newest" && "$(printf '%s\n%s\n' "$newest" "$glibc_floor" | sort -V | tail -1)" != "$glibc_floor" ]]; then
        echo "$bin needs glibc $newest, above the floor $glibc_floor" >&2
        exit 5
    fi
    # Only canary_probe carries the build provenance string (src/canary.rs);
    # the other binaries are tied to the commit by the archive build and by
    # the checksum manifest. Require the exact commit in that carrier.
    if [[ "$bin" == "canary_probe" ]] && ! strings -a "$path" | grep -q -F "$commit"; then
        echo "canary_probe does not embed commit $commit" >&2
        exit 6
    fi
    (cd "$rel" && shasum -a 256 "$bin") >> "$manifest"
done
echo "$commit" > "$out/COMMIT"
echo "verified: $out (commit $commit, glibc floor $glibc_floor)"
cat "$manifest"

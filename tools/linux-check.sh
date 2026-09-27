#!/usr/bin/env bash
# Supplemental Linux tests in an existing Podman VM; never pull or reconfigure it.
set -euo pipefail
stratum_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
stratum_image=${STRATUM_RUST_IMAGE:-85d3116eeb31c371bc51214ee0d7f4c5655d5b6f903d448fff4d1ed8af272fd2}
if ! podman image exists "$stratum_image"; then
  echo 'Cached Rust image is unavailable. Set STRATUM_RUST_IMAGE to an installed Linux image with Rust 1.98.0.' >&2
  exit 2
fi
mkdir -p "$stratum_root/target/linux-aarch64" "$stratum_root/scratch/linux-aarch64"
if [ "$#" -eq 0 ]; then
  set -- cargo test --locked --offline --workspace --all-targets
fi
exec podman run --rm --network none --read-only --pids-limit 128 --cpus 2 --memory 1g \
  --tmpfs /tmp:rw,size=256m -e RUSTUP_TOOLCHAIN=1.98.0 \
  -v "$stratum_root:/workspace:ro" \
  -v "$stratum_root/target/linux-aarch64:/workspace/target:rw" \
  -v "$stratum_root/scratch/linux-aarch64:/workspace/scratch:rw" \
  -w /workspace "$stratum_image" "$@"

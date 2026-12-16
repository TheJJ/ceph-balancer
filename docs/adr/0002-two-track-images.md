# 2. The balancer image is built for both ceph-nix tracks

Status: accepted (owner, 2026-12-16). Updates the base named in ADR 0001 (now our ceph-nix image, not CentOS Stream 9 + EPEL).

## Context
- Both ceph-nix tracks are maintained (Tentacle v20.2.5-N, Umbrella v21.2.0-N); the balancer runs next to the cluster's
  Ceph, so it needs both. The image was built only on Tentacle.
- Deployed specs reference `sha-<commit>` (Tentacle); they must not change meaning.

## Decision
- One Dockerfile with two digest-pinned base stages (`base-tentacle`, `base-umbrella`, the latest ceph-nix release of each)
  and `--build-arg TRACK` (default `tentacle`). CI builds a matrix over the tracks from the same commit.
- Unsuffixed tags stay Tentacle; every tag also exists as `-tentacle` and `-umbrella` (`sha-<commit>`, branch, release tag).
- The same smoke test runs on both; only the expected `ceph --version` differs.

## Consequences
- Two images per push; one track failing does not hide the other (`fail-fast: false`).
- The unsuffixed tag keeps meaning Tentacle until a deliberate change (new ADR).

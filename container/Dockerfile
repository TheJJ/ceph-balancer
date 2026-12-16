# Build from the repo root: docker build -f container/Dockerfile .
# Based on our own ceph-nix image (Nix-built Ceph with python3, jq, flock, coreutils), one per maintained track, each pinned
# by digest (Tentacle: ceph-nix v20.2.5-11, Umbrella: v21.2.0-10), selected with --build-arg TRACK=tentacle|umbrella
# (default tentacle, so a plain build is the Tentacle image). Not on an upstream Ceph image or EPEL: it is the Ceph image that runs on every host, including the
# pre-AVX2 CPUs, and a dnf install of ceph-common 20.2.5 from EPEL broke on 2026-12-14 (thrift 0.25 rebuild). There is no
# package manager in it, so the build has no RUN step: files are copied in, the user is numeric.
ARG TRACK=tentacle

FROM ghcr.io/lhns/ceph-nix@sha256:2c770a489fcff401946a9708e7ffe65c1b9a50622b5fa3359ccd757fa7a1ee93 AS base-tentacle
FROM ghcr.io/lhns/ceph-nix@sha256:1c817576943503d0ee5f8a87c5dffca92121a561f496b6ccee6158ab2fa5d25f AS base-umbrella

FROM base-${TRACK}

LABEL org.opencontainers.image.source="https://github.com/lhns/ceph-balancer" \
      org.opencontainers.image.description="JJ ceph-balancer (placementoptimizer.py) with a gated apply loop, for a cephadm custom container" \
      org.opencontainers.image.licenses="GPL-3.0-or-later"

# The placementoptimizer.py checksum is checked by CI (image.yml), the ceph version by the smoke test.
COPY placementoptimizer.py /usr/local/lib/ceph-balancer/placementoptimizer.py
COPY container/gates.sh /usr/local/lib/ceph-balancer/gates.sh
COPY container/cycle.sh /usr/local/bin/jj-cycle
COPY container/runner.sh /usr/local/bin/jj-runner
COPY container/ceph-via-mon.py /usr/local/bin/ceph

# fixed hash seed: the balancer breaks ties in the iteration order of string sets, so without it every run on the
# same state picks a different (equally valid) plan, and a manual run can't reproduce a cycle
ENV HOME=/tmp \
    PYTHONHASHSEED=0 \
    CEPH_ARGS="--name client.balancer --keyring /etc/ceph/ceph.client.balancer.keyring"
# uid/gid 41167 (no passwd entry needed): cephadm runs a custom container as the image user, and /etc/ceph of an
# _admin host holds a root-only admin keyring; the balancer keyring is owned by 41167, mode 0400. The state dir
# (/var/lib/ceph-balancer/runs) is a mount of the spec.
USER 41167:41167
ENTRYPOINT ["/usr/local/bin/jj-runner"]

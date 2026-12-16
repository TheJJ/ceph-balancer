# ceph-balancer container

Runs the unmodified `placementoptimizer.py` of this repo as a cephadm custom container (`service_type: container`):
every `JJ_INTERVAL` seconds one cycle checks the mode, the leader and the cluster gates, balances, validates the
printed `ceph osd pg-upmap-items` / `rm-pg-upmap-items` lines and applies them. The image is
`ghcr.io/lhns/ceph-balancer`, built by `.github/workflows/image.yml`; it is based on our ceph-nix image, pinned by digest, in two variants (see Tracks and tags).
A spec template is in [balancer.example.yaml](balancer.example.yaml). The container runs as uid/gid 41167 with the
identity from `CEPH_ARGS` (`client.balancer`, keyring `/etc/ceph/ceph.client.balancer.keyring`).

## Tracks and tags

One image per maintained ceph-nix track, built from the same commit (ADR 0002):

| variant | base (pinned by digest in [Dockerfile](Dockerfile)) | Ceph | tags |
|---|---|---|---|
| Tentacle | `ghcr.io/lhns/ceph-nix` v20.2.5-11 | 20.2.5 | `sha-<commit>`, `sha-<commit>-tentacle`, branch `master`, `master-tentacle`, release `vX`, `vX-tentacle` |
| Umbrella | `ghcr.io/lhns/ceph-nix` v21.2.0-10 | 21.2.0 | `sha-<commit>-umbrella`, `master-umbrella`, `vX-umbrella` |

The tags without a suffix always mean Tentacle (the deployed specs use them); pin a spec by the `tag@digest` of the CI run
summary. The smoke test runs on both, with the expected Ceph version per track. Build locally with
`docker build -f container/Dockerfile .` (Tentacle) or `--build-arg TRACK=umbrella`.

## Credentials

The image's `ceph` ([ceph-via-mon.py](ceph-via-mon.py), ahead of `/usr/bin/ceph` in `PATH`) sends mgr commands
(`pg dump`, `pg stat`, `osd df`) to the mon, which proxies them to the active mgr. The upstream CLI would send them to
the mgr directly; for that it needs the mgr map, which the mon only gives to `allow service mon r`, and that cap also
allows `config dump` (all secrets in the mon config database). So the client has command-level mon caps only and no
mgr caps:

```sh
ceph auth get-or-create client.balancer mon '
  allow command "versions", allow command "health", allow command "df",
  allow command "osd dump", allow command "osd tree", allow command "osd pool ls",
  allow command "osd crush dump", allow command "osd crush class ls", allow command "osd crush class ls-osd",
  allow command "pg dump", allow command "pg stat", allow command "osd df",
  allow command "mgr stat", allow command "mgr metadata",
  allow command "osd pg-upmap-items", allow command "osd rm-pg-upmap-items",
  allow command "config-key ls",
  allow command "config-key get" with key prefix osd-disk/move/,
  allow command "config-key get" with key prefix lhns/ceph-balancer/' > /dev/null
ceph orch client-keyring set client.balancer label:balancer --owner 41167:41167 --mode 0400
```

`config dump`, `config get`, `auth *`, `config-key get` outside the two prefixes, `orch *` and any other write are
refused (EACCES).

## Update

Change the `image:` line of the spec to the new `tag@digest` (from the CI run summary), then
`ceph orch apply -i balancer.yaml`. Only the `container.balancer.*` daemons restart.

cephadm redeploys a custom container when its dependencies (none), `extra_container_args` or
`extra_entrypoint_args` change, not when only its image does. So the example spec repeats the image as the
entrypoint argument through a YAML alias (`&image` / `*image`, resolved by the YAML parser of `ceph orch apply`): one line to change, and
the changed argument triggers the redeploy. `jj-runner` only logs it. Without the alias, follow `apply` with
`ceph orch redeploy container.balancer`.

## Mode (config-key)

`ceph config-key get lhns/ceph-balancer/mode` (override the key with `JJ_MODE_KEY`):

| value | effect |
|---|---|
| `apply` | balance and apply |
| `dry-run` | balance, print the commands, apply nothing. Also the default when the key does not exist |
| `pause` | do nothing, before any other ceph call. Any unknown value counts as `pause` (with an error line) |

The key and the leader are checked at the start and again right before applying; applying needs `apply` and the leader at the second check.
A key that cannot be read (other than missing) fails the cycle.

## Leader

Run the service on every mgr host (label). A cycle acts only when the active mgr runs on this host (short names;
this host = `JJ_HOST` or the first line of `JJ_HOSTNAME_FILE`, the bind-mounted `/etc/hostname`), otherwise it logs
`skipped: not the leader` and ends. `JJ_LEADER=always` skips the check (tests, manual runs).

## Settings (environment)

| variable | default | meaning |
|---|---|---|
| `JJ_INTERVAL` | 21600 | seconds from one cycle start to the next |
| `JJ_START_DELAY` | 60 | wait before the first cycle |
| `JJ_CYCLE_TIMEOUT` | 5400 | seconds before a whole cycle is killed |
| `JJ_BALANCE_TIMEOUT` | 3600 | seconds before the balancer itself is killed |
| `JJ_MAX_PG_MOVES` / `JJ_MAX_MOVE_ATTEMPTS` | 500 / 100 | balancer limits |
| `JJ_MAX_PENDING` | 50 | gate: more PGs backfilling or recovering skips the cycle |
| `JJ_ALLOW_DEGRADED` | false | `true` removes the degraded/undersized gate |
| `JJ_EXTRA_ARGS` | empty | appended to the balancer call, split into words |
| `JJ_STATE_DIR` | /var/lib/ceph-balancer | run files go to `$JJ_STATE_DIR/runs` (also the lock `.lock`) |
| `JJ_KEEP_RUNS` | 200 | newest runs kept |
| `JJ_MODE_KEY`, `JJ_HOST`, `JJ_HOSTNAME_FILE`, `JJ_LEADER` | see above | |

`jj-runner --once` runs one cycle and exits with its exit code. The container log (`podman logs`, journald) has one
UTC-timestamped line per step. Each balancer run writes `<UTC time>.upmaps` (the commands), `.log` (the balancer's
`-v` output) and `.time` (wall time, peak memory) to the `runs` directory, which the spec keeps under the daemon directory.

## Tests

`python -m unittest discover -s container/tests -v` (needs bash and jq).

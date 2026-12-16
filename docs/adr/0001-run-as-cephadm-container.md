# 0001: Run the balancer as a cephadm custom container

Status: proposed

## Context
- `placementoptimizer.py` ran from an Ansible playbook on a schedule. Its gates (osd-disk move tickets, PG states,
  down hosts, data-movement flags, merges, degraded PGs, pending moves, pools changing pg_num) and the validation of
  its output are the logic around the script.
- The balancer changes more often than Ceph or the host OS. An update must touch neither.
- Two alternatives were rejected:
  - A mode inside Ceph's mgr balancer module: every balancer fix becomes a Ceph image release and an mgr restart.
  - A systemd timer on the hosts (e.g. a NixOS module): ties it to one host OS while the cluster runs CentOS and
    NixOS hosts, and a fix becomes a host rebuild.
- cephadm runs any image as a `service_type: container` service: placed by label, logged to journald, managed with
  `ceph orch`, independent of the host OS and of the Ceph image.

## Decision
- One image, `ghcr.io/lhns/ceph-balancer`, built by CI from this repo: CentOS Stream 9, upstream `ceph-common` pinned
  to the cluster's release, the unmodified `placementoptimizer.py` (checksum checked at build) and `container/`:
  `gates.sh` (the playbook's gates), `jj-cycle` (one cycle), `jj-runner` (the loop).
- The spec pins the image by tag and digest. Updating the balancer means changing that line and `ceph orch apply`;
  that restarts only `container.balancer.*`. cephadm does not redeploy a custom container when only its image
  changes, so the spec repeats the image as the entrypoint argument through a YAML alias; a changed
  `extra_entrypoint_args` triggers the redeploy.
- Credentials: a dedicated `client.balancer` with command-level mon caps only (read the maps, `pg dump`/`osd df`,
  `osd pg-upmap-items`, `osd rm-pg-upmap-items`, `config-key get` under two prefixes), no mgr caps.
  The image's `ceph` sends mgr commands to the mon, which proxies them to the mgr: the upstream CLI would need the mgr
  map, which the mon gives only with `allow service mon r`, and that cap also allows `config dump`.
- `ceph orch client-keyring set` writes the keyring on the labelled hosts; the container binds `/etc/ceph` read-only
  and runs as uid 41167, which owns only that keyring. No key is in the spec or the image.
- Pause switch: config-key `lhns/ceph-balancer/mode` = `apply` | `dry-run` | `pause`, read every cycle and again
  just before applying. Missing means `dry-run`; anything unknown means `pause`.
- Single runner: the service runs on every host with label `balancer` (the mgr hosts); a cycle acts only on the host
  of the active mgr, as read from the mgr map. Instances derive the same answer from the same map, without a lease.

## Consequences
- The client cannot read the mon config database, auth or config-keys outside its prefixes, and cannot change
  anything except upmaps.
- The mgr commands rely on the mon's mgr proxy and on a small patch of `ceph_argparse.send_command`, tied to the
  ceph-common version; the image build fails if that function changes shape. `pg dump` output passes through the mon.
- The image carries its own `ceph` CLI; when the cluster moves to a new Ceph release, the image follows (one ARG).
- Idle runners sit on the standby mgr hosts (one sleeping shell each).
- Keyring rotation or a mon address change reaches the container without a restart, because the directory, not the
  files, is bound.

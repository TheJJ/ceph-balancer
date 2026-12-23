"""Shared test helpers: a fake `ceph` serving canned files, a jq wrapper, a python3 wrapper and a flock stub."""
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest

CONTAINER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASH, JQ = shutil.which("bash"), shutil.which("jq")

FAKE_CEPH = """#!/bin/sh
# canned answers from $FAKE_CEPH_DIR; every call is logged to calls.log; anything unknown fails the test
d=$FAKE_CEPH_DIR
args="$*"
echo "$args" >> "$d/calls.log"
case "$args" in
  "config-key ls") cat "$d/keys.json" ;;
  "config-key get "*)
    f="$d/key.$(echo "${args#config-key get }" | tr '/' '_')"
    if [ -f "$d/key.error" ] && [ "${args#config-key get }" = "lhns/ceph-balancer/mode" ]; then
      echo "Error EIO: " >&2; exit 5
    fi
    if [ -f "$f.rc" ]; then echo "Error: " >&2; exit "$(cat "$f.rc")"; fi  # a read failing with this exit code
    if [ -f "$f" ]; then cat "$f"; else echo "Error ENOENT: " >&2; exit 2; fi ;;
  "pg stat -f json") cat "$d/pg_stat.json" ;;
  "osd tree down -f json") cat "$d/tree_down.json" ;;
  "osd dump -f json") cat "$d/osd_dump.json" ;;
  "mgr stat -f json") cat "$d/mgr_stat.json" ;;
  "mgr metadata "*" -f json") cat "$d/mgr_meta.json" ;;
  "osd pg-upmap-items "* | "osd rm-pg-upmap-items "*)
    echo "$args" >> "$d/writes.log"
    if [ -f "$d/fail_on" ] && [ "$args" = "$(cat "$d/fail_on")" ]; then echo "Error EINVAL" >&2; exit 22; fi ;;
  *) echo "fake ceph: unexpected command: $*" >&2; exit 22 ;;
esac
"""
# jq.exe of Windows writes CRLF; -b does not
JQ_WRAPPER = '#!/bin/sh\nexec "%s" -b "$@"\n'
PY_WRAPPER = '#!/bin/sh\nexec "%s" "$@"\n'
FLOCK_STUB = "#!/bin/sh\nexit 0\n"

# the stub balancer: records its argv, runs the canned actions, prints the canned upmaps
STUB_SCRIPT = r"""
import json, os, sys
d = os.environ["STUB_DIR"]
with open(os.path.join(d, "argv.json"), "w") as f:
    json.dump(sys.argv[1:], f)
actions = os.path.join(d, "actions.json")
if os.path.exists(actions):
    for path, content in json.load(open(actions)):
        with open(path, "w", newline="\n") as f:
            f.write(content)
epoch = os.path.join(d, "epoch_failures")  # number of attempts that fail like a safe gather
if os.path.exists(epoch) and int(open(epoch).read()) > 0:
    n = int(open(epoch).read())
    open(epoch, "w").write(str(n - 1))
    sys.stderr.write("RuntimeError: Cluster osdmap epoch changed during information gathering (e.g. a pg)\n")
    sys.exit(1)
sys.stderr.write("stub log line 1\nstub log line 2\n")
out = os.path.join(d, "stub_out.txt")
if os.path.exists(out):
    sys.stdout.buffer.write(open(out, "rb").read())
rc = os.path.join(d, "stub_rc")
sys.exit(int(open(rc).read()) if os.path.exists(rc) else 0)
"""


def pool(pool_id, name, pg_num=32, target=None, pending=None, pgp_target=None, flags="hashpspool"):
    return {"pool": pool_id, "pool_name": name, "pg_num": pg_num,
            "pg_num_target": pg_num if target is None else target,
            "pg_num_pending": pg_num if pending is None else pending,
            "pg_placement_num": pg_num, "pg_placement_num_target": pg_num if pgp_target is None else pgp_target,
            "flags_names": flags}


def canned(**over):
    data = {
        "pg_stat": {"pg_summary": {"num_pg_by_state": [{"name": "active+clean", "num": 100}]}},
        "tree_down": {"nodes": []},
        "osd_dump": {"flags": "noout,sortbitwise", "pools": [pool(1, "rbd"), pool(2, "cephfs")]},
        "keys": [],
        "mgr_stat": {"active_name": "a"},
        "mgr_meta": {"hostname": "host1.example.org"},
    }
    data.update(over)
    return data


@unittest.skipUnless(BASH and JQ, "needs bash and jq")
class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name.replace("\\", "/")
        self.bin = self.root + "/bin"
        self.fake = self.root + "/ceph"
        self.state = self.root + "/state"
        os.makedirs(self.bin)
        os.makedirs(self.fake)
        self.write(self.bin + "/ceph", FAKE_CEPH, executable=True)
        self.write(self.bin + "/python3", PY_WRAPPER % sys.executable.replace("\\", "/"), executable=True)
        if os.name == "nt":
            self.write(self.bin + "/jq", JQ_WRAPPER % JQ.replace("\\", "/"), executable=True)
        if not shutil.which("flock"):
            self.write(self.bin + "/flock", FLOCK_STUB, executable=True)

    def write(self, path, text, executable=False):
        with open(path, "w", newline="\n") as f:
            f.write(text)
        if executable:
            os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)

    def read(self, path):
        try:
            with open(path) as f:
                return f.read()
        except FileNotFoundError:
            return ""

    def load(self, data):
        """Write the canned cluster `data` for the fake ceph."""
        for name in ("pg_stat", "tree_down", "osd_dump", "keys", "mgr_stat", "mgr_meta"):
            if name in data:
                self.write("%s/%s.json" % (self.fake, name), json.dumps(data[name]))
        for key, value in data.get("tickets", {}).items():
            self.write(self.fake + "/key." + key.replace("/", "_"), value)

    def env(self, **extra):
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], FAKE_CEPH_DIR=self.fake)
        env.update(extra)
        return env

    def run_bash(self, args, env, timeout=60):
        return subprocess.run([BASH] + args, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              universal_newlines=True, timeout=timeout)

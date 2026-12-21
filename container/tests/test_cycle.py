"""One balance cycle (container/cycle.sh) against a fake ceph and a stub balancer."""
import json
import os
import shutil
import subprocess
import unittest

from common import BASH, CONTAINER, STUB_SCRIPT, Base, canned, pool

CYCLE = CONTAINER.replace("\\", "/") + "/cycle.sh"
RUNNER = CONTAINER.replace("\\", "/") + "/runner.sh"
MODE_FILE = "key.lhns_ceph-balancer_mode"
UPMAPS = ("ceph osd pg-upmap-items 1.a 3 4 5 6\n"
          "ceph osd rm-pg-upmap-items 2.1f\n"
          "ceph osd pg-upmap-items 1.b 7 8\n")


class Cycle(Base):
    def setUp(self):
        super().setUp()
        self.stub = self.root + "/stub.py"
        self.write(self.stub, STUB_SCRIPT)
        self.load(canned())
        self.write(self.fake + "/stub_out.txt", UPMAPS)

    def set_mode(self, value):
        self.write("%s/%s" % (self.fake, MODE_FILE), value)

    def cycle(self, **extra):
        settings = dict(JJ_SCRIPT=self.stub, JJ_STATE_DIR=self.state, JJ_HOST="host1", STUB_DIR=self.fake,
                        JJ_GATES=CONTAINER.replace("\\", "/") + "/gates.sh")
        settings.update(extra)
        env = self.env(**settings)
        return self.run_bash([CYCLE], env)

    def writes(self):
        return self.read(self.fake + "/writes.log").splitlines()

    def calls(self):
        return self.read(self.fake + "/calls.log")

    def argv(self):
        return json.loads(self.read(self.fake + "/argv.json") or "null")

    def runs(self):
        d = self.state + "/runs"
        return sorted(f for f in os.listdir(d) if not f.startswith("."))

    def test_missing_key_is_a_dry_run(self):
        p = self.cycle()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.writes(), [])
        self.assertIn("dry run: 3 upmap commands not applied", p.stdout)
        self.assertIn("ceph osd rm-pg-upmap-items 2.1f", p.stdout)
        ups = [f for f in self.runs() if f.endswith(".upmaps")]
        self.assertEqual(len(ups), 1)
        self.assertTrue(any(f.endswith(".log") for f in self.runs()))
        self.assertNotIn(b"\r", open(self.state + "/runs/" + ups[0], "rb").read())

    def test_apply_applies_every_line_in_order(self):
        self.set_mode("apply\n")
        p = self.cycle()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.writes(), [l[len("ceph "):] for l in UPMAPS.splitlines()])
        self.assertIn("applied 3 of 3 upmap commands", p.stdout)

    def test_balance_command_line(self):
        self.cycle()
        a = self.argv()
        self.assertEqual(a[0], "-v")
        self.assertEqual(a[1:3], ["balance", "--max-pg-moves"])
        self.assertIn("500", a)
        self.assertIn("--max-move-attempts=100", a)
        self.assertEqual(a[-1], "--skip-down-osds")
        self.assertNotIn("--only-poolid", a)
        self.assertFalse([x for x in a if "\\" in x])  # a stray backslash would reach the balancer

    def test_extra_args_follow_only_poolid(self):
        dump = {"flags": "", "pools": [pool(1, "rbd"), pool(5, "merging", pg_num=41, target=32), pool(10, "cephfs")]}
        self.load(canned(osd_dump=dump))
        self.cycle(JJ_EXTRA_ARGS="--osdfrom fullest", JJ_MAX_PG_MOVES="7")
        a = self.argv()
        self.assertEqual(a[-4:], ["--only-poolid", "1,10", "--osdfrom", "fullest"])
        self.assertIn("7", a)
        self.assertEqual(a.count("--only-poolid"), 1)

    def test_pause_skips_before_anything_else(self):
        self.set_mode("pause")
        p = self.cycle()
        self.assertEqual(p.returncode, 0)
        self.assertIn("skipped: paused", p.stdout)
        self.assertNotIn("osd dump", self.calls())
        self.assertNotIn("mgr", self.calls())
        self.assertIsNone(self.argv())

    def test_unknown_value_is_pause_with_an_error(self):
        self.set_mode("aply")
        p = self.cycle()
        self.assertEqual(p.returncode, 0)
        self.assertIn("unknown value 'aply'", p.stdout)
        self.assertIn("skipped: paused", p.stdout)
        self.assertIsNone(self.argv())

    def test_not_leader_is_skipped(self):
        self.set_mode("apply")
        p = self.cycle(JJ_HOST="other.example.org")
        self.assertEqual(p.returncode, 0)
        self.assertIn("skipped: not the leader (active mgr a runs on host1, this is other)", p.stdout)
        self.assertIsNone(self.argv())
        self.assertNotIn("osd dump", self.calls())

    def test_no_active_mgr_is_skipped(self):
        self.load(canned(mgr_stat={"active_name": ""}))
        p = self.cycle()
        self.assertEqual(p.returncode, 0)
        self.assertIn("skipped: no active mgr", p.stdout)

    def test_leader_always_bypasses_the_check(self):
        p = self.cycle(JJ_HOST="other", JJ_LEADER="always")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertNotIn("mgr", self.calls())
        self.assertIsNotNone(self.argv())

    def test_host_comes_from_the_file(self):
        self.write(self.root + "/hostname", "host1.lan\n")
        p = self.cycle(JJ_HOST="", JJ_HOSTNAME_FILE=self.root + "/hostname")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIsNotNone(self.argv())

    def test_closed_gate_does_not_run_the_balancer(self):
        self.set_mode("apply")
        self.load(canned(osd_dump={"flags": "nobackfill", "pools": [pool(1, "rbd")]}))
        p = self.cycle()
        self.assertEqual(p.returncode, 0)
        self.assertIn("skipped: nobackfill is set", p.stdout)
        self.assertIsNone(self.argv())
        self.assertEqual(self.writes(), [])

    def test_invalid_output_applies_nothing(self):
        self.set_mode("apply")
        self.write(self.fake + "/stub_out.txt", UPMAPS + "ceph osd purge 1 --yes-i-really-mean-it\n")
        p = self.cycle()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("unexpected balancer output", p.stdout)
        self.assertIn("ceph osd purge 1", p.stdout)
        self.assertEqual(self.writes(), [])

    def test_mode_flips_to_pause_before_apply(self):
        self.set_mode("apply")
        self.write(self.fake + "/actions.json", json.dumps([["%s/%s" % (self.fake, MODE_FILE), "pause"]]))
        p = self.cycle()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.writes(), [])
        self.assertRegex(p.stdout, r"dry run: 3 upmap commands not applied .*mode changed to pause")

    def test_leader_changes_before_apply(self):
        self.set_mode("apply")
        self.write(self.fake + "/actions.json",
                   json.dumps([[self.fake + "/mgr_meta.json", json.dumps({"hostname": "host2"})]]))
        p = self.cycle()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.writes(), [])
        self.assertRegex(p.stdout, r"dry run: 3 upmap commands not applied .*not the leader")

    def test_mode_read_error_does_nothing(self):
        self.write(self.fake + "/key.error", "")
        p = self.cycle()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("cannot read config-key", p.stdout)
        self.assertIsNone(self.argv())
        self.assertEqual(self.writes(), [])

    def test_failing_apply_stops(self):
        self.set_mode("apply")
        self.write(self.fake + "/fail_on", "osd rm-pg-upmap-items 2.1f")
        p = self.cycle()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("failed after 1 of 3: ceph osd rm-pg-upmap-items 2.1f", p.stdout)
        self.assertEqual(len(self.writes()), 2)

    def test_script_failure_shows_the_log_tail(self):
        self.set_mode("apply")
        self.write(self.fake + "/stub_rc", "3")
        p = self.cycle()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("balancer failed (exit 3)", p.stdout)
        self.assertIn("stub log line 2", p.stdout)
        self.assertEqual(self.writes(), [])

    def fake_sleep(self):
        self.write(self.bin + "/sleep", '#!/bin/sh\necho "$@" >> "$FAKE_CEPH_DIR/sleeps.log"\n', executable=True)

    def test_epoch_change_while_gathering_is_retried(self):
        self.set_mode("apply")
        self.fake_sleep()
        self.write(self.fake + "/epoch_failures", "2")
        p = self.cycle()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.read(self.fake + "/sleeps.log").split(), ["20", "20"])
        self.assertEqual(p.stdout.count("the osdmap changed while gathering"), 2)
        self.assertEqual(len(self.writes()), 3)
        self.assertNotIn("--unsafe-gather", self.read(self.fake + "/argv.json"))

    def test_epoch_change_gives_up_after_five_attempts(self):
        self.set_mode("apply")
        self.fake_sleep()
        self.write(self.fake + "/epoch_failures", "9")
        p = self.cycle()
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(self.read(self.fake + "/sleeps.log").split(), ["20"] * 4)
        self.assertIn("balancer failed (exit 1)", p.stdout)
        self.assertEqual(self.read(self.fake + "/epoch_failures"), "4")
        self.assertEqual(self.writes(), [])

    def test_other_failures_are_not_retried(self):
        self.set_mode("apply")
        self.fake_sleep()
        self.write(self.fake + "/stub_rc", "3")
        self.cycle()
        self.assertEqual(self.read(self.fake + "/sleeps.log"), "")

    def test_invalid_settings_fail(self):
        for var, value in (("JJ_MAX_PG_MOVES", "0"), ("JJ_MAX_MOVE_ATTEMPTS", "x"), ("JJ_MAX_PENDING", "-1"),
                           ("JJ_BALANCE_TIMEOUT", "x"), ("JJ_LEADER", "maybe")):
            p = self.cycle(**{var: value})
            self.assertNotEqual(p.returncode, 0, var)
            self.assertIn(var, p.stdout)

    def test_prune_keeps_the_newest_runs(self):
        d = self.state + "/runs"
        os.makedirs(d)
        for i in range(1, 6):
            for ext in ("upmaps", "log", "time"):
                self.write("%s/2020010%dT000000Z.%s" % (d, i, ext), "x")
        self.write(d + "/notes.txt", "keep")
        p = self.cycle(JJ_KEEP_RUNS="3")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        stamps = sorted({f.split(".")[0] for f in self.runs() if f[0].isdigit()})
        self.assertEqual(len(stamps), 3)
        self.assertEqual(stamps[:2], ["20200104T000000Z", "20200105T000000Z"])
        self.assertIn("notes.txt", self.runs())

    @unittest.skipUnless(shutil.which("flock"), "needs flock")
    def test_lock_held_is_skipped(self):
        os.makedirs(self.state + "/runs")
        holder = subprocess.Popen([BASH, "-c", 'exec 9> "%s/runs/.lock"; flock -n 9; echo held; sleep 30' % self.state],
                                  stdout=subprocess.PIPE, universal_newlines=True)
        try:
            self.assertEqual(holder.stdout.readline().strip(), "held")
            p = self.cycle()
        finally:
            holder.kill()
            holder.wait()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("skipped: another cycle holds the lock", p.stdout)
        self.assertIsNone(self.argv())


class Runner(Base):
    def test_once_passes_the_exit_code_through(self):
        for rc in (0, 3):
            cyc = "%s/cycle%d.sh" % (self.root, rc)
            self.write(cyc, "#!/bin/sh\necho cycle ran\nexit %d\n" % rc, executable=True)
            p = self.run_bash([RUNNER, "--once"], self.env(JJ_CYCLE=cyc))
            self.assertEqual(p.returncode, rc, p.stderr)
            self.assertIn("cycle ran", p.stdout)

    def test_invalid_interval_fails(self):
        p = self.run_bash([RUNNER, "--once"], self.env(JJ_INTERVAL="soon"))
        self.assertNotEqual(p.returncode, 0)


if __name__ == "__main__":
    unittest.main()

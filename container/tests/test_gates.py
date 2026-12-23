"""The cluster gates (container/gates.sh), run with bash, real jq and a fake `ceph`; ported from the playbook's test."""
import json
import os
import unittest

from common import CONTAINER, Base, canned, pool

GATES = CONTAINER.replace("\\", "/") + "/gates.sh"


class Gates(Base):
    def gate(self, data, **variables):
        """The output lines of the gates for the canned cluster `data`."""
        self.load(data)
        p = self.run_bash([GATES], self.env(**variables))
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout.splitlines()

    def test_ok_without_changing_pools(self):
        self.assertEqual(self.gate(canned()), ["ok"])

    def test_changing_pool_is_excluded_and_listed(self):
        dump = {"flags": "noout", "pools": [pool(1, "rbd"), pool(5, "merging", pg_num=41, target=32, pending=41),
                                            pool(3, "frozen", pg_num=8, target=16, flags="hashpspool,nopgchange"),
                                            pool(7, "pgp", pgp_target=16), pool(10, "cephfs")]}
        lines = self.gate(canned(osd_dump=dump))
        self.assertEqual(lines[0], "only-poolid=1,10")
        self.assertEqual(len(lines), 2)
        self.assertRegex(lines[-1], r"^ok, .*merging \(5\)")
        for text in ("frozen (3)", "pgp (7)"):
            self.assertIn(text, lines[-1])

    def test_all_pools_changing_is_skipped(self):
        dump = {"flags": "", "pools": [pool(5, "merging", pg_num=41, target=32)]}
        lines = self.gate(canned(osd_dump=dump))
        self.assertRegex(lines[-1], r"^skipped: all pools change pg_num or pgp_num")

    def test_changing_pool_and_only_pool_in_extra_args_is_skipped(self):
        dump = {"flags": "", "pools": [pool(1, "rbd"), pool(5, "merging", pg_num=41, target=32)]}
        for extra in ("--only-pool rbd", "-x --only-poolid 1"):
            lines = self.gate(canned(osd_dump=dump), JJ_EXTRA_ARGS=extra)
            self.assertRegex(lines[-1], r"^skipped: .*merging \(5\).*--only-pool")
        # no changing pool: the argument is the owner's business
        self.assertEqual(self.gate(canned(), JJ_EXTRA_ARGS="--only-pool rbd"), ["ok"])

    def test_merge_in_flight_is_skipped(self):
        dump = {"flags": "", "pools": [pool(1, "rbd"), pool(5, "merging", pg_num=41, target=32, pending=40)]}
        self.assertEqual(self.gate(canned(osd_dump=dump)), ["skipped: PG merge in flight in pool merging"])

    def test_premerge_pg_is_skipped(self):
        stat_ = {"pg_summary": {"num_pg_by_state": [{"name": "active+clean", "num": 98},
                                                    {"name": "remapped+premerge+backfill_wait", "num": 2}]}}
        lines = self.gate(canned(pg_stat=stat_))
        self.assertRegex(lines[-1], r"^skipped: 2 PGs .*premerge")

    def test_peering_pg_is_still_skipped(self):
        stat_ = {"pg_summary": {"num_pg_by_state": [{"name": "peering", "num": 1}]}}
        self.assertRegex(self.gate(canned(pg_stat=stat_))[-1], r"^skipped: 1 PGs peering")

    def test_osd_disk_move_ticket_is_skipped(self):
        key = "osd-disk/move/osd.12"
        ticket = json.dumps({"schema": 1, "phase": "in-up", "pause": {"balance": True}})
        lines = self.gate(canned(keys=[key, "lhns/other"], tickets={key: ticket}))
        self.assertEqual(lines, ["skipped: osd-disk move in progress (osd-disk/move/osd.12, phase in-up)"])
        done = json.dumps({"pause": {"balance": False}})
        self.assertEqual(self.gate(canned(keys=[key], tickets={key: done})), ["ok"])

    def test_ticket_removed_since_the_listing_is_ignored(self):
        # ENOENT (exit 2): the move ended between the listing and the read
        self.assertEqual(self.gate(canned(keys=["osd-disk/move/osd.12"])), ["ok"])

    def test_ticket_read_failure_fails_the_gates(self):
        key = "osd-disk/move/osd.12"
        for rc in (1, 110):
            self.load(canned(keys=[key]))
            self.write(self.fake + "/key.osd-disk_move_osd.12.rc", str(rc))
            p = self.run_bash([GATES], self.env())
            self.assertNotEqual(p.returncode, 0, p.stdout)
            self.assertIn(key, p.stderr)
            self.assertNotIn("ok", p.stdout)

    def test_pending_limit_and_degraded(self):
        moving = {"pg_summary": {"num_pg_by_state": [{"name": "active+clean", "num": 90},
                                                     {"name": "active+remapped+backfilling", "num": 10}]}}
        self.assertEqual(self.gate(canned(pg_stat=moving)), ["ok"])
        self.assertRegex(self.gate(canned(pg_stat=moving), JJ_MAX_PENDING="9")[-1], r"^skipped: 10 PGs moving, more than 9")
        degraded = {"pg_summary": {"num_pg_by_state": [{"name": "active+undersized+degraded", "num": 3}]}}
        self.assertRegex(self.gate(canned(pg_stat=degraded))[-1], r"^skipped: 3 PGs degraded or undersized")
        self.assertEqual(self.gate(canned(pg_stat=degraded), JJ_ALLOW_DEGRADED="true"), ["ok"])

    def test_flags_down_osds_and_node_flags(self):
        for flag in ("norebalance", "nobackfill", "norecover"):
            dump = {"flags": "noout,%s,sortbitwise" % flag, "pools": [pool(1, "rbd")]}
            self.assertEqual(self.gate(canned(osd_dump=dump)), ["skipped: %s is set" % flag])
        down = {"nodes": [{"type": "host", "name": "h"}, {"type": "osd", "name": "osd.1"}]}
        self.assertEqual(self.gate(canned(tree_down=down)), ["skipped: 1 OSDs down"])
        dump = {"flags": "", "crush_node_flags": {"-3": ["noout"]}, "pools": [pool(1, "rbd")]}
        self.assertRegex(self.gate(canned(osd_dump=dump))[-1], r"^skipped: 1 crush nodes carry noout")

    def test_failing_ceph_command_fails_the_gates(self):
        os.remove(self.bin + "/ceph")
        self.write(self.bin + "/ceph", "#!/bin/sh\necho boom >&2\nexit 1\n", executable=True)
        self.load(canned())
        p = self.run_bash([GATES], self.env())
        self.assertNotEqual(p.returncode, 0)


if __name__ == "__main__":
    unittest.main()

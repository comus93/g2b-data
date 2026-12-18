"""Operator-side limits and protocol tests using only synthetic local fixtures."""
from datetime import datetime
import json
from pathlib import Path
import tempfile
import unittest
from ops.local_common import (KNOWN_OLD,KST,MIN_GUARD,SERVICES,Stop,atomic_json,disk_guard,quota_vector,sha256)
from ops.local_run import admission_basis,admitted_delta,args_from_plan,completion,core_env,receipt

class LocalOps(unittest.TestCase):
    def base(self):
        return {"request":"sample-test-01","mode":"day","release_sha":"c"*40,
                "quota_kst_day":"2026-12-18","per_service_caps":dict.fromkeys(SERVICES,120),
                "prior_external_attempts":KNOWN_OLD.copy(),"run_budget":40,"transport_retries":2,
                "max_seconds":900,"min_free_bytes":MIN_GUARD,"max_workspace_bytes":2*1024**3,
                "max_growth_bytes":512*1024**2,"reviewed_day_sha":None,"reviewed_pilot_sha":None}

    def test_full_approval_limits_including_sample_guard_and_kst_stale(self):
        p=self.base(); now=datetime(2026,12,18,20,tzinfo=KST)
        self.assertEqual(sum(KNOWN_OLD.values()),117)
        self.assertEqual(args_from_plan(p,now),p["per_service_caps"])
        for bad in (p|{"run_budget":401},p|{"mode":"other"},p|{"quota_kst_day":"2026-12-17"},
                    p|{"prior_external_attempts":KNOWN_OLD|{"bids":19}},
                    p|{"min_free_bytes":MIN_GUARD-1},p|{"max_workspace_bytes":2*1024**3+1}):
            with self.subTest(bad=bad),self.assertRaises(Stop):args_from_plan(bad,now)
        with self.assertRaises(Stop):args_from_plan(p,datetime(2026,12,18,23,59,tzinfo=KST))

    def test_prior_seeding_once_with_durable_admission_deltas(self):
        caps=dict.fromkeys(SERVICES,500)
        zero=dict.fromkeys(SERVICES,0)
        self.assertEqual(admission_basis(zero,zero,KNOWN_OLD,caps),KNOWN_OLD)
        old=KNOWN_OLD|{"bids":26}
        expected=KNOWN_OLD|{"bids":22}
        baseline=admission_basis(old,KNOWN_OLD,expected,caps)
        # Six earlier local bids persist, and new external evidence adds only 2.
        self.assertEqual(baseline["bids"],28)
        after=baseline|{"bids":29,"contracts":46}
        used=admitted_delta(after,baseline,caps,10,2,expected,expected)
        self.assertEqual((used["bids"],used["contracts"]), (1,1))
        env=core_env(caps,{"kst_day":"2026-12-18","attempts":expected},None)
        self.assertEqual(json.loads(env["G2B_DAILY_LIMITS_JSON"]),caps)
        self.assertEqual(json.loads(env["G2B_PRIOR_ATTEMPTS_JSON"])["attempts"],expected)
        self.assertNotIn("DATA_GO_KR_API_KEY",env)
        with self.assertRaises(Stop):admitted_delta(after,baseline,caps,10,4,expected,expected)
        with self.assertRaises(Stop):admission_basis(old,expected,KNOWN_OLD,caps)

    def test_output_allowlist_never_decodes_provider_rows_into_progress_log(self):
        data={"outcome":"complete","reason":"https://provider?k=veryprivate","attempted_calls":8,
              "raw_records":[{"supplier":"private corp"}],"service_circuits":{"bids":"connection_reset",
              "standard":"secrettext"},"service_attempts":{"bids":3,"private service":7},
              "summary":{"days_total":1,"days_complete":1,"windows_total":26,"windows_complete":26,
                         "windows_pending":0,"windows_invalid":0,"verified_pages":29,
                         "process_windows_total":1,"process_windows_complete":1,"outside":"private data"}}
        result=receipt(json.dumps(data).encode()); out=json.dumps(result)
        self.assertTrue(completion(result,1))
        self.assertFalse(completion(result,61))
        for s in ("veryprivate","private corp","secrettext","private service","private data"):
            self.assertNotIn(s,out)
        self.assertFalse(completion({"summary":result["summary"]|{"process_windows_complete":0}},1))

    def test_exclusive_seal_and_capacity_ignores_no_hidden_subtree(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);p=root/"receipt.json"
            atomic_json(p,{"scope":"synthetic"})
            first=sha256(p)
            with self.assertRaises(Stop):atomic_json(p,{"scope":"different"})
            self.assertEqual(first,sha256(p))
            sub=root/"other";sub.mkdir();(sub/"pending.sqlite-journal").write_bytes(b"x"*128)
            with self.assertRaises(Stop):disk_guard(root,1,64)
            (root/"external-file").symlink_to(p)
            with self.assertRaises(Stop):disk_guard(root,1,4096)

if __name__=="__main__":unittest.main()

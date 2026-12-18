"""Synthetic exact two-receipt and same-day quota gates; no live APIs."""
from contextlib import redirect_stdout
from datetime import datetime
from io import StringIO
import json
import os
import unittest
from unittest.mock import patch
from ops.drive import Problem
from ops.source_receipts import (
    DAY_NONCE,DAY_WORKFLOW,FIRST_WORKFLOW,KST,LEGACY,ORIGINAL_COMMIT,ORIGINAL_ID,
    PREVIOUS,PROBE_COMMIT,PROBE_ID,PROBE_WORKFLOW,check_counts,permit_first,verify_source_receipts,
)

NOW=datetime(2026,12,18,15,tzinfo=KST)
DATE="2026-12-18T04:55:00Z"
R={"run_id":8901,"head_sha":"c"*40,"source_day":"2026-12-17",
   "attempts":{"bids":35,"awards":31,"contracts":109,"standard":140,"process":2}}

def doc(i,p,title,h,conclusion="failure"):
    return dict(id=i,path=p+"@main",head_sha=h,head_branch="main",event="push",run_attempt=1,status="completed",
                display_title=title,conclusion=conclusion,created_at=DATE,updated_at=DATE,run_started_at=DATE)

OLD=doc(ORIGINAL_ID,LEGACY,"G2B ops smoke-day",ORIGINAL_COMMIT)
SMOKE=doc(PROBE_ID,PROBE_WORKFLOW,"G2B one source retry",PROBE_COMMIT)
COMPLETE=doc(R["run_id"],DAY_WORKFLOW,"G2B one resilient day check",R["head_sha"],"success")
PILOT=doc(8902,FIRST_WORKFLOW,"G2B first bounded historical checkpoint","d"*40)|{"status":"in_progress"}

class Fake:
    def __init__(self,rows):
        self.rows={r["id"]:r for r in rows}
    def run(self,id):return self.rows[id]
    def get(self,path):return {"workflow_runs":list(self.rows.values()),"total_count":len(self.rows)}
    def skipped_legacy_source(self,row):return bool(row.get("known_skipped_step"))

class ReceiptsTests(unittest.TestCase):
    def test_split_receipts_and_exact_declared_source_day(self):
        nonce={"action":"one-resilient-day-check","kst_day":"2026-12-18","source_day":"2026-12-17",
               "probe_run_id":PROBE_ID}
        with patch("ops.source_receipts.subprocess.run"), \
             patch("ops.source_receipts.subprocess.check_output",return_value=json.dumps(nonce)) as checked, \
             redirect_stdout(StringIO()):
            self.assertEqual(verify_source_receipts(R,Fake([SMOKE,COMPLETE])),R)
            self.assertEqual(checked.call_args.args[0][-1],R["head_sha"]+":"+DAY_NONCE)
            for mod in [dict(path=LEGACY),dict(head_sha="f"*40),dict(conclusion="failure"),dict(run_attempt=2)]:
                with self.assertRaises(Problem):verify_source_receipts(R,Fake([SMOKE,COMPLETE|mod]))
            checked.return_value=json.dumps(nonce|{"source_day":"2026-12-16"})
            with self.assertRaises(Problem):verify_source_receipts(R,Fake([SMOKE,COMPLETE]))

    def test_same_day_with_exact_prior_admissions_only_and_no_extra_source_run(self):
        rows=[OLD,SMOKE,COMPLETE,PILOT]
        with patch.dict(os.environ,{"GITHUB_RUN_ID":"8902","GITHUB_SHA":"d"*40},clear=True),redirect_stdout(StringIO()):
            combined=permit_first(NOW,R,Fake(rows))
            self.assertEqual(combined,{k:R["attempts"][k]+PREVIOUS[k] for k in PREVIOUS})
            manual=doc(9234,LEGACY,"G2B ops day-check","a"*40,"success")
            with self.assertRaises(Problem):permit_first(NOW,R,Fake(rows+[manual]))
            with self.assertRaises(Problem):permit_first(NOW,R,Fake([OLD,COMPLETE,PILOT]))
            with self.assertRaises(Problem):permit_first(NOW,R,Fake(rows+[manual|{"status":"queued"}]))
            permit_first(NOW,R,Fake(rows+[manual|{"event":"schedule","known_skipped_step":True}]))

    def test_decline_forged_budget_and_no_real_source_spend(self):
        good=R["attempts"]
        self.assertEqual(check_counts(good),good)
        for bad in (good|{"bids":499},good|{"awards":True},good|{"process":-1},
                    good|{"awards":0},good|{"standard":600}):
            with self.assertRaises(Problem):check_counts(bad)

if __name__=="__main__":unittest.main()

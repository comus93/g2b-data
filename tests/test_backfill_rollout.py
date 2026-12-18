"""One-time historical rollout checks with only synthetic source and storage receipts."""
from contextlib import redirect_stdout
from datetime import datetime,timedelta
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from ops.backfill_rollout import (ABS_BYTES,CALL_BUDGET,GROWTH_BYTES,KST,RUN_SECONDS,
                                  bounded_initial,main_gate,pristine)
from ops.drive import Drive,Problem,new_db
from test_drive_uat import Endpoint

class RolloutTests(unittest.TestCase):
    def guard_env(self,mode="first-backfill"):
        return dict(
            G2B_DAY_ACCEPTED="true",G2B_INITIAL_ROLLOUT=mode,GITHUB_REPOSITORY="comus93/g2b-data",
            GITHUB_REF="refs/heads/main",GITHUB_EVENT_NAME="push",GITHUB_RUN_ATTEMPT="1",
            GITHUB_SHA="a"*40,G2B_CHECKED_HEAD="a"*40,G2B_RELEASE_SHA="b"*40,
            G2B_SOURCE_PREFLIGHT_RUN_ID="50224947229",G2B_SOURCE_PREFLIGHT_KST_DAY="2026-12-18",
            G2B_ROLLOUT_REQUEST_KST_DAY="2026-12-18")
    def test_same_day_only_after_exact_receipts_and_any_routine_gate_blocks(self):
        actual=datetime(2026,12,18,12,tzinfo=KST)
        with patch.dict(os.environ,self.guard_env(),clear=True):
            main_gate("first-backfill",actual)
        for key,value in (("G2B_SOURCE_PREFLIGHT_KST_DAY","2026-12-20"),("G2B_DAY_ACCEPTED","false"),
                          ("G2B_BACKFILL_ENABLED","true"),("G2B_PREFLIGHT_ENABLED","true"),
                          ("G2B_SCHEDULE_ENABLED","true"),("G2B_MUTATION_APPROVED","true"),("GITHUB_RUN_ATTEMPT","2"),
                          ("G2B_ROLLOUT_REQUEST_KST_DAY","2026-12-19")):
            with patch.dict(os.environ,self.guard_env()|{key:value},clear=True),self.assertRaises(Problem):
                main_gate("first-backfill",actual)
        with patch.dict(os.environ,self.guard_env("backfill-readiness")|{"DATA_GO_KR_API_KEY":"synthetic"},clear=True),self.assertRaises(Problem):
            main_gate("backfill-readiness",actual)

    def test_remote_empty_is_structural_not_local_vacuum_binary(self):
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/"remote.db";new_db(p);before=p.read_bytes()
            with sqlite3.connect(p) as db: db.execute("VACUUM")
            self.assertNotEqual(p.read_bytes(),before)
            target=Endpoint(p,"live","known")
            dest=Path(temp)/"local.db"
            pristine(target,dest,target.meta())
            self.assertEqual(dest.read_bytes(),p.read_bytes())
            with sqlite3.connect(p) as db: db.execute("CREATE TABLE unexpected(k)")
            bad=Endpoint(p,"live","known")
            with self.assertRaisesRegex(Problem,"structurally pristine"):pristine(bad,dest,bad.meta())

    def test_40_call_path_and_verified_checkpoint_only(self):
        with tempfile.TemporaryDirectory() as temp:
            for pages,status in ((0,75),(1,1),(1,75)):
                root=Path(temp)/f"case-{pages}-{status}";root.mkdir()
                p=root/"stage.db";seed=root/"fixture.db";new_db(seed)
                target=Endpoint(seed,"live","known")
                target.props0["testedSha"]="b"*40
                target.props0["testedHead"]=target.head
                now=datetime.now(KST)
                day=now.date().isoformat()
                def fixture(path,args,collect=False):
                    mode=args[0]
                    if mode=="backfill":
                        self.assertTrue(collect)
                        self.assertEqual(json.loads(os.environ["G2B_EFFECTIVE_DAILY_LIMITS_JSON"])["bids"],2)
                        for k,n in (("--run-budget",CALL_BUDGET),("--max-seconds",RUN_SECONDS),
                                    ("--max-growth-bytes",GROWTH_BYTES),("--max-db-bytes",ABS_BYTES)):
                            self.assertEqual(args[args.index(k)+1],str(n))
                        with sqlite3.connect(path) as db:
                            db.execute("CREATE TABLE collection_state(status)")
                            db.execute("INSERT INTO collection_state VALUES ('pending')")
                            db.execute("CREATE TABLE quota_usage(kst_day,service,attempts)")
                            db.execute("INSERT INTO quota_usage VALUES(?,?,?)",(day,"bids",1))
                        return status,dict(mode=mode,attempted_calls=1,reason="run_budget_exhausted")
                    if mode=="verify": return 0,dict(mode=mode)
                    self.assertIn("--progress",args)
                    return 0,dict(mode=mode,backfill_summary=dict(
                        dates_planned=90,streams_planned=2340,dates_complete=0,received_pages=pages))
                limits=json.dumps(dict.fromkeys(("bids","awards","contracts","standard","process"),120))
                with patch.dict(os.environ,{"G2B_DAILY_LIMITS_JSON":limits,"G2B_RELEASE_SHA":"b"*40,"GITHUB_RUN_ID":"5555","GITHUB_SHA":"c"*40},clear=True), \
                     patch.object(Drive,"from_env",return_value=target),patch("ops.backfill_rollout.permit_first",return_value={"bids":498,"awards":0,"contracts":0,"standard":0,"process":0}), \
                     patch("ops.backfill_rollout.storage_admit"),patch("ops.backfill_rollout.command",side_effect=fixture), \
                     redirect_stdout(StringIO()) as out:
                    if status==75 and pages==1: bounded_initial(p,now,{})
                    else:
                        expected="no verified page" if not pages else "initial slice failed"
                        with self.assertRaisesRegex(Problem,expected): bounded_initial(p,now,{})
                self.assertEqual(target.published,int(status==75 and pages==1))
                if target.published:
                    self.assertEqual(target.props0["baselineReady"],"false")
                    self.assertEqual(target.props0["checkpointGithubRun"],"5555")
                    self.assertEqual(target.props0["checkpointGithubHead"],"c"*40)
                    self.assertEqual(target.props0["verifiedCheckpointHead"],target.head)
                    self.assertNotIn(target.head,out.getvalue())
                    self.assertIn("checkpoint_incomplete_not_promoted",out.getvalue())
                    self.assertNotIn("opaque-unit",out.getvalue())
                    self.assertEqual(target.props0["quotaBooked"],"1,0,0,0,0")
                else:
                    self.assertNotIn("checkpointGithubRun",target.props0)
                    self.assertEqual(target.props0["quotaBooked"],"2,40,40,40,40")

if __name__=="__main__":unittest.main()

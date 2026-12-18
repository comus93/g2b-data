"""Synthetic r06 runtime tests; neither Drive nor procurement is contacted."""
from contextlib import redirect_stdout
from io import StringIO
import json
import os
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from ops.drive import Problem
from ops.resilient_day import CAP,DAY,PRIOR,RETRIES,SECONDS,SOURCE,SPENT,WORKFLOW,day_bounds,full_day,history,safe_child
from test_source_retry import Fake

class DayRecovery(unittest.TestCase):
    def test_only_both_fixed_prior_runs_and_single_main_attempt(self):
        t="2026-12-18T04:00:00Z"
        def record(i,p,title,sha):
            return dict(id=i,path=p,head_branch="main",event="push",run_attempt=1,display_title=title,
                        head_sha=sha,status="completed",conclusion="failure",run_started_at=t,
                        created_at=t,updated_at=t)
        earlier=[record(i,*facts) for i,facts in PRIOR.items()]
        current=record(9999,WORKFLOW+"@refs/heads/main","G2B one resilient day check","c"*40)|{"status":"in_progress"}
        def go(entries):
            history(opener=Fake(dict(total_count=len(entries),workflow_runs=entries)))
        with patch.dict(os.environ,{"GH_ACTIONS_READ_TOKEN":"fake","GITHUB_RUN_ID":"9999","GITHUB_SHA":"c"*40},
                        clear=True),redirect_stdout(StringIO()):
            go([*earlier,current])
            cases=[[*earlier,current,earlier[0]|{"id":199}],
                   [earlier[0],earlier[1]|{"head_sha":"d"*40},current],
                   [earlier[1],current],[*earlier,current|{"run_attempt":2}],
                   [*earlier,current|{"path":WORKFLOW+"@another-ref"}]]
            for rows in cases:
                with self.assertRaises(Problem):go(rows)

    def test_exact_no_drive_bounded_one_day_cli_and_spend_before_attempt(self):
        started=[]
        def mock(cmd,**kw):
            started.append(cmd)
            self.assertEqual(kw["timeout"],SECONDS)
            self.assertEqual(cmd[cmd.index("--date")+1],SOURCE)
            self.assertEqual(cmd[cmd.index("--budget")+1],"20")
            self.assertEqual(cmd[cmd.index("--run-budget")+1],str(CAP))
            self.assertEqual(cmd[cmd.index("--transport-retries")+1],str(RETRIES))
            self.assertIn("--fail-fast",cmd);self.assertNotIn("smoke",cmd)
            self.assertEqual(json.loads(kw["env"]["G2B_DAILY_LIMITS_JSON"]),
                             {k:CAP-v for k,v in SPENT.items()})
            self.assertFalse(any(k.startswith("G2B_DRIVE") for k in kw["env"]))
            with sqlite3.connect(cmd[cmd.index("--db")+1]) as db:
                db.execute("CREATE TABLE quota_usage(kst_day,service,attempts)")
                db.execute("INSERT INTO quota_usage VALUES(?,?,?)",(DAY.isoformat(),"bids",2))
            return type("Child",(),{"returncode":75,"stdout":b'{"service_errors":{}}'})()
        with patch.dict(os.environ,{"DATA_GO_KR_API_KEY":"synthetic-in-test"},clear=True), \
            patch("ops.resilient_day.subprocess.run",side_effect=mock), \
            patch("ops.resilient_day.print_day",return_value=False),redirect_stdout(StringIO()) as out:
            with self.assertRaisesRegex(Problem,"incomplete"):full_day()
        self.assertEqual(len(started),1)
        self.assertIn('"bids": 6',out.getvalue())
        self.assertNotIn("synthetic-in-test",out.getvalue())

    def test_report_only_measured_minimum_including_unknown_streams(self):
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/"test.db"
            with sqlite3.connect(p) as db:
                db.execute("CREATE TABLE collection_state(stream,expected,observed,status,cycle,day)")
                db.executemany("INSERT INTO collection_state VALUES(?,?,?,?,?,?)",[
                    ("getBidPblancListInfoThng02:goods",484,100,"blocked","baseline",SOURCE),
                    ("getScsbidListSttusThng:goods",373,0,"pending","baseline",SOURCE),
                    ("getCntrctInfoListThng:goods",4246,0,"pending","baseline",SOURCE),
                    ("getDataSetOpnStdCntrctInfo:all",9386,0,"pending","baseline",SOURCE),
                ])
            self.assertEqual(day_bounds(p),{"primary_streams_total":26,"known_source_totals":4,
                "verified_streams":0,"minimum_primary_calls_for_day":168})

    def test_retry_count_only_exact_safe_types_and_no_raw_text(self):
        s=safe_child({"transport_retries":2,"reason":"network_timeout",
                      "transport_retry_reasons":{"network_timeout":1,"connection_reset":1}})
        self.assertEqual(s["extra_transport_attempts"],2)
        self.assertEqual(s["admitted_retry_types"],{"network_timeout":1,"connection_reset":1})
        o=safe_child({"transport_retries":3,"reason":"provider private payload",
                      "transport_retry_reasons":{"garbage external URL":3}})
        self.assertEqual(o["extra_transport_attempts"],3)
        self.assertIsNone(o["admitted_retry_types"])
        self.assertNotIn("provider private payload",json.dumps(o))
        self.assertIsNone(safe_child({"transport_retries":9})["extra_transport_attempts"])

    def test_done_requires_child_attempt_count_equal_sqlite(self):
        def proc(cmd,**k):
            with sqlite3.connect(cmd[cmd.index("--db")+1]) as db:
                db.execute("CREATE TABLE quota_usage(kst_day,service,attempts)")
                db.execute("INSERT INTO quota_usage VALUES(?,?,?)",(DAY.isoformat(),"bids",2))
            return type("Child",(),{"returncode":0,"stdout":b'{"attempted_calls":2,"transport_retries":1}'})()
        with patch.dict(os.environ,{"DATA_GO_KR_API_KEY":"fake"},clear=True), \
             patch("ops.resilient_day.subprocess.run",side_effect=proc), \
             patch("ops.resilient_day.print_day",return_value=True),redirect_stdout(StringIO()) as out:
            full_day()
        self.assertIn("Verified Dec17",out.getvalue())
        def inconsistent(cmd,**k):
            r=proc(cmd,**k); r.stdout=b'{"attempted_calls":3,"transport_retries":1}';return r
        with patch.dict(os.environ,{"DATA_GO_KR_API_KEY":"fake"},clear=True), \
             patch("ops.resilient_day.subprocess.run",side_effect=inconsistent), \
             patch("ops.resilient_day.print_day",return_value=True),redirect_stdout(StringIO()), \
             self.assertRaisesRegex(Problem,"ledger"):
            full_day()

    def test_drive_config_fails_before_paging(self):
        with patch.dict(os.environ,{"G2B_DRIVE_FILE_ID":"fake"},clear=True), \
            patch("ops.resilient_day.subprocess.run") as call:
            with self.assertRaisesRegex(Problem,"Drive"):full_day()
            call.assert_not_called()

if __name__=="__main__":unittest.main()

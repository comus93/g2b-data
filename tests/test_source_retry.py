"""Synthetic replay and fail-fast tests. Never touch provider endpoints."""
from contextlib import redirect_stdout
from datetime import datetime
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from g2b.db import connect
from g2b.engine import SERVICES,Session,collect,smoke
from g2b.wire import SourceError
from ops.drive import Problem
from ops.source_retry import DAY,KST,OLD,PREVIOUS,PREVIOUS_HEAD,REPO,RETRY,history,retry

class Fake:
    def __init__(self,value):self.value=json.dumps(value).encode()
    def open(self,req,timeout):
        self.request=req
        return self
    def __enter__(self):return self
    def __exit__(self,*a):return False
    def read(self,sz):return self.value[:sz]

class WireFailure:
    def __init__(self):self.count=0
    def get(self,*a):
        self.count+=1
        raise SourceError("http_401")

class RetryTests(unittest.TestCase):
    def test_exact_known_prior_and_same_day_extra_prevents_credentials(self):
        today="2026-12-18T00:37:48Z"
        yday="2026-12-17T07:00:00Z"
        prior=dict(path=OLD,id=PREVIOUS,event="push",head_branch="main",head_sha=PREVIOUS_HEAD,
                   name="G2B ops smoke-day",display_title="G2B ops smoke-day",status="completed",
                   conclusion="failure",run_attempt=1,run_started_at=today)
        current=dict(path=RETRY,id=5678,event="push",head_branch="main",head_sha="a"*40,
                     status="in_progress",run_attempt=1)
        old=dict(path=OLD,id=123,created_at=yday,updated_at=yday,run_started_at=yday,status="completed")
        with patch.dict(os.environ,{"GH_ACTIONS_READ_TOKEN":"fake","GITHUB_RUN_ID":"5678","GITHUB_SHA":"a"*40},clear=True),redirect_stdout(StringIO()):
            def run(items):history(datetime(2026,12,18,13,tzinfo=KST),opener=Fake(dict(total_count=len(items),workflow_runs=items)))
            run([prior,current,old])
            run([prior|{"path":OLD+"@main","name":"G2B private collector operations"},
                 current|{"path":RETRY+"@refs/heads/main"},old])
            for bad in ([prior|{"head_sha":"b"*40},current],
                        [prior,current,old|{"updated_at":today}],
                        [prior,current,old|{"status":"queued"}],
                        [prior,current,old|{"path":OLD+"@unexpected"}],
                        [prior,current|{"run_attempt":2}]):
                with self.assertRaises(Problem):run(bad)
    def test_first_upstream_failure_stops_smoke_and_day_without_retries(self):
        for mode in ("smoke","day"):
            with tempfile.TemporaryDirectory() as d:
                c=connect(Path(d)/"fake.db"); wire=WireFailure()
                sess=Session(c,wire,mode,20,240,dict.fromkeys(SERVICES,240),fail_fast=True)
                r,_=(smoke(sess,"2026-12-17") if mode=="smoke"
                      else collect(sess,mode,"2026-12-17","2026-12-17"))
                self.assertEqual((r,wire.count),(1,1));c.close()
    def test_no_day_if_process_return_missing_or_transport_only(self):
        for process in (False,True):
            expected=[("smoke",5),("day",240)] if process else [("smoke",5)]
            calls=[]
            def invoke(path,mode,cap,timeout):
                calls.append((mode,cap))
                if mode=="day":path.touch()
                return 0
            with patch.dict(os.environ,{},clear=True),patch("ops.source_retry.invoke",side_effect=invoke), \
                 patch("ops.source_retry.verified_process",return_value=process), \
                 patch("ops.source_retry.print_probe",return_value=True),patch("ops.source_retry.print_day",return_value=True), \
                 patch("ops.source_retry.counts",return_value={}),redirect_stdout(StringIO()):
                if process:retry()
                else:
                    with self.assertRaises(Problem):retry()
            self.assertEqual(calls,expected)
    def test_drive_scope_cannot_accidentally_coexist(self):
        with patch.dict(os.environ,{"G2B_DRIVE_OAUTH":"fake"},clear=True),patch("ops.source_retry.invoke") as call:
            with self.assertRaises(Problem):retry()
            call.assert_not_called()

if __name__=="__main__":unittest.main()

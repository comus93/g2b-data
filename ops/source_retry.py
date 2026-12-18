"""Strict one-time authorized exception for the 2026-12-18 read-only retry."""
from datetime import date,datetime,timedelta,timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter,sleep
from urllib.parse import urlencode
from urllib.request import Request,build_opener
from .drive import NoRedirect,Problem
from .evidence import print_day,print_probe,safe_reason
from .run import KST,SERVICES,counts,counters

DAY=date(2026,12,18)
PREVIOUS=50193701184
PREVIOUS_HEAD="d16b9822df0b78a55bde331e8f261e85fb9d3052"
REPO="comus93/g2b-data"
NONCE=".github/g2b-source-retry-request.json"
RETRY=".github/workflows/g2b-source-retry.yml"
OLD=".github/workflows/g2b-ops.yml"
GUARDED={RETRY,OLD,".github/workflows/smoke.yml",".github/workflows/g2b-first-backfill.yml"}

def stop(message):raise Problem(message)
def context(now):
    if (now.date()!=DAY or now.hour>=23 or os.environ.get("GITHUB_REPOSITORY")!=REPO
            or os.environ.get("GITHUB_EVENT_NAME")!="push" or os.environ.get("GITHUB_REF")!="refs/heads/main"
            or os.environ.get("GITHUB_RUN_ATTEMPT")!="1"):
        stop("retry outside the one approved KST date or main push context")
    q=json.loads(Path(NONCE).read_text())
    if (set(q)!={"action","kst_day","previous_run_id","reviewed_implementation"} or q["action"]!="one-source-retry"
            or q["kst_day"]!=DAY.isoformat() or q["previous_run_id"]!=PREVIOUS
            or not re.fullmatch("[a-f0-9]{40}",str(q["reviewed_implementation"]))):
        stop("retry manifest does not match this sole previously authorized attempt")
    if subprocess.check_output(["git","rev-list","--count","HEAD","--",NONCE],text=True).strip()!="1":
        stop("retry manifest must be its first historical commit")
    sha=q["reviewed_implementation"]
    subprocess.run(["git","merge-base","--is-ancestor",sha,"HEAD"],check=True,stdout=subprocess.DEVNULL)
    subprocess.run(["git","diff","--quiet",sha,"HEAD","--",".",":(exclude)"+NONCE],check=True)
    return q

def history(now,opener=None):
    token=os.environ.get("GH_ACTIONS_READ_TOKEN")
    run=int(os.environ["GITHUB_RUN_ID"])
    head=os.environ["GITHUB_SHA"]
    if not token or run==PREVIOUS or not re.fullmatch("[a-f0-9]{40}",head):
        stop("missing current source retry Actions evidence")
    horizon=(datetime.combine(DAY,datetime.min.time(),KST)-timedelta(days=1)).astimezone(timezone.utc)
    req=Request("https://api.github.com/repos/"+REPO+"/actions/runs?"+urlencode(
                    {"branch":"main","created":">="+horizon.strftime("%Y-%m-%dT%H:%M:%SZ"),"per_page":100}),
                headers={"Authorization":"Bearer "+token,"Accept":"application/vnd.github+json"})
    try:
        with (opener or build_opener(NoRedirect())).open(req,timeout=20) as response:
            blob=response.read(2*1024*1024+1)
        if len(blob)>2*1024*1024: stop("retry history response exceeded limit")
        report=json.loads(blob)
        rows=report["workflow_runs"]
        if type(rows) is not list or report["total_count"]!=len(rows) or len(rows)>=100:
            stop("retry repository history cannot prove a unique attempt")
        prior=None; current=None
        for r in rows:
            path,sep,ref=r["path"].partition("@")
            if path not in GUARDED:continue
            if sep and ref not in ("main","refs/heads/main"):
                stop("credential-capable workflow history has an unexpected ref")
            r=r|{"path":path}
            if r["id"]==PREVIOUS:prior=r;continue
            if r["id"]==run:current=r;continue
            # Any same-day or overlapping read-capable job is counted, even if it failed/skipped.
            if r["status"]!="completed" or any(datetime.fromisoformat(r[k]).astimezone(KST).date()>=DAY
                    for k in ("created_at","updated_at","run_started_at")):
                stop("another current-day or overlapping credential-capable run is visible")
        if not (prior and prior["path"]==OLD and prior["event"]=="push" and prior["head_branch"]=="main"
                and prior["head_sha"]==PREVIOUS_HEAD
                and prior["display_title"]=="G2B ops smoke-day" and prior["status"]=="completed"
                and prior["conclusion"]=="failure" and prior["run_attempt"]==1
                and datetime.fromisoformat(prior["run_started_at"]).astimezone(KST).date()==DAY):
            stop("prior exact approved source proof not verified")
        if not (current and current["path"]==RETRY and current["event"]=="push" and current["head_branch"]=="main"
                and current["head_sha"]==head and current["status"]=="in_progress" and current["run_attempt"]==1):
            stop("current one-time retry not uniquely identifiable")
    except (ValueError,KeyError,TypeError,AttributeError,OSError):
        stop("failed to verify sole prior and current credentialed run")
    print("One extra date-bound authenticated retry admitted; previous and current run identity verified.",flush=True)

def invoke(path,mode,cap,timeout):
    env={k:os.environ[k] for k in ("PATH","HOME","LANG","LC_ALL","TZ","PYTHONPATH","DATA_GO_KR_API_KEY") if k in os.environ}
    if not env.get("DATA_GO_KR_API_KEY"): stop("source secret not configured")
    env["G2B_DAILY_LIMITS_JSON"]=json.dumps(dict.fromkeys(SERVICES,cap))
    env["PYTHONDONTWRITEBYTECODE"]="1"
    args=[sys.executable,"-m","g2b",mode,"--db",str(path),"--date",(DAY-timedelta(days=1)).isoformat(),
          "--budget","20","--run-budget",str(cap),"--fail-fast"]
    start=perf_counter()
    try:
        p=subprocess.run(args,env=env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                         timeout=timeout,check=False)
    except subprocess.TimeoutExpired:
        if path.is_file():
            print("watchdog_attempts="+json.dumps(counters(path,DAY.isoformat()),sort_keys=True),flush=True)
        stop("source retry hit hard wall-clock watchdog; stopped without another request")
    print("retry stage=%s attempts=%s wall_ms=%d exit=%d" %
          (mode,json.dumps(counters(path,DAY.isoformat()) if path.is_file() else {},sort_keys=True),
           round((perf_counter()-start)*1000),p.returncode),flush=True)
    if len(p.stdout)<=65536:
        try:
            body=json.loads(p.stdout)
            from g2b.streams import BUSINESS,STREAMS,process_stream
            ids=set(STREAMS)|{process_stream(b).id for b in BUSINESS}
            safe={k:safe_reason(v) for k,v in body.get("service_errors",{}).items() if k in ids}
            if safe: print("blocked_streams="+json.dumps(safe,sort_keys=True),flush=True)
        except (ValueError,AttributeError,TypeError):
            pass
    return p.returncode

def verified_process(path):
    if not path.is_file():return False
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True) as db:
        hit=db.execute("""SELECT total,page_rows FROM smoke_results
                        WHERE service='process' AND outcome='reachable_nonempty'""").fetchone()
    return bool(hit and all(type(x) is int and x>0 for x in hit))

def retry():
    for name in os.environ:
        if (name.startswith("G2B_DRIVE_") or name=="G2B_EXPECT_HEAD") and os.environ[name]:
            stop("this read-only run must not have Drive credentials")
    d=(DAY-timedelta(days=1)).isoformat()
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as temp:
        smoke=Path(temp)/"smoke.db"
        r=invoke(smoke,"smoke",5,170)
        live=print_probe(smoke,d)
        if r!=0 or not live or not verified_process(smoke):
            stop("five-service verification (including actual nonempty matching process response) did not pass; no day-check")
        # A new process has a new upstream pacer. Preserve spacing across this boundary.
        sleep(1)
        whole=Path(temp)/"day.db"
        r=invoke(whole,"day",240,420)
        good=whole.is_file() and print_day(whole,d)
        if r!=0 or not good: stop("full day failed or was incomplete; no acceptance or storage changes")
        print("All source reads were bounded/read-only. Verified aggregate rows "+json.dumps(counts(whole),sort_keys=True))

if __name__=="__main__":
    try:
        now=datetime.now(KST)
        context(now)
        history(now)
        if sys.argv[1:] == ["execute"]:retry()
        elif sys.argv[1:] != ["check"]:stop("unsupported source retry stage")
    except Problem as e:sys.exit("Retry stopped: "+str(e))
    except Exception as e:sys.exit("Retry stopped: "+type(e).__name__)

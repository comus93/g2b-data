"""One new, reviewed, read-only recovery of the specific Dec17 whole-day audit."""
from datetime import date,datetime,timedelta,timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter
from urllib.parse import urlencode
from urllib.request import Request,build_opener
from .drive import NoRedirect,Problem
from .evidence import print_day,safe_reason
from .run import KST,SERVICES,counts,counters

DAY=date(2026,12,18)
SOURCE="2026-12-17"
REPO="comus93/g2b-data"
NONCE=".github/g2b-resilient-day-request.json"
WORKFLOW=".github/workflows/g2b-resilient-day.yml"
CAP=500
SECONDS=1200
RETRIES=8
# Independently read from the two known Actions records; this is counted
# admission evidence, not proof the provider billed every attempt.
SPENT={"bids":4,"awards":2,"contracts":2,"standard":2,"process":1}
PRIOR={
 50193701184:(".github/workflows/g2b-ops.yml","G2B ops smoke-day","d16b9822df0b78a55bde331e8f261e85fb9d3052"),
 50224947229:(".github/workflows/g2b-source-retry.yml","G2B one source retry","18811612282ddc234abbec33349d21de79596bcc"),
}
GUARDED={WORKFLOW,".github/workflows/smoke.yml",".github/workflows/g2b-first-backfill.yml",
         *(p[0] for p in PRIOR.values())}

def stop(msg): raise Problem(msg)

def context(now):
    if (now.date()!=DAY or now.hour>=23 or os.getenv("GITHUB_REPOSITORY")!=REPO
            or os.getenv("GITHUB_EVENT_NAME")!="push" or os.getenv("GITHUB_REF")!="refs/heads/main"
            or os.getenv("GITHUB_RUN_ATTEMPT")!="1"):
        stop("one-time day recovery restricted to the independently approved KST day/main push")
    req=json.loads(Path(NONCE).read_text())
    sha=req.get("reviewed_implementation")
    if (req!={"action":"one-resilient-day-check","kst_day":DAY.isoformat(),"source_day":SOURCE,
              "probe_run_id":50224947229,"reviewed_implementation":sha}
            or not isinstance(sha,str) or not re.fullmatch("[a-f0-9]{40}",sha)):
        stop("one-time reviewed source day/qualified probe receipt not specified")
    if subprocess.check_output(["git","rev-list","--count","HEAD","--",NONCE],text=True).strip()!="1":
        stop("day recovery request must be its first historical commit")
    subprocess.run(["git","merge-base","--is-ancestor",sha,"HEAD"],check=True,stdout=subprocess.DEVNULL)
    subprocess.run(["git","diff","--quiet",sha,"HEAD","--",".",":(exclude)"+NONCE],check=True)

def stamp_day(s):
    t=datetime.fromisoformat(s)
    if t.tzinfo is None: stop("unverified workflow timestamp")
    return t.astimezone(KST).date()

def history(opener=None):
    token=os.getenv("GH_ACTIONS_READ_TOKEN")
    rid=int(os.environ["GITHUB_RUN_ID"])
    head=os.environ["GITHUB_SHA"]
    if not token or not re.fullmatch("[a-f0-9]{40}",head) or rid in PRIOR:
        stop("Actions read receipt unavailable or belongs to previous credential use")
    horizon=(datetime.combine(DAY,datetime.min.time(),KST)-timedelta(days=1)).astimezone(timezone.utc)
    url="https://api.github.com/repos/"+REPO+"/actions/runs?"+urlencode(
                    {"branch":"main","created":">="+horizon.strftime("%Y-%m-%dT%H:%M:%SZ"),"per_page":100})
    req=Request(url,headers={"Authorization":"Bearer "+token,"Accept":"application/vnd.github+json"})
    try:
        with (opener or build_opener(NoRedirect())).open(req,timeout=20) as r:
            blob=r.read(2*1024*1024+1)
        if len(blob)>2*1024*1024: stop("history too large to prove no extra source use")
        report=json.loads(blob); rows=report["workflow_runs"]
        if type(rows) is not list or report["total_count"]!=len(rows) or len(rows)>=100:
            stop("history too incomplete to prove no extra source use")
        seen=set()
        for item in rows:
            raw,sep,ref=item["path"].partition("@")
            if raw not in GUARDED: continue
            if sep and ref not in ("main","refs/heads/main"): stop("credential-capable run has unexpected ref")
            item_id=item["id"]
            if item_id==rid or item_id in PRIOR:
                if item_id in seen or item["run_attempt"]!=1 or item["head_branch"]!="main" or item["event"]!="push":
                    stop("duplicate or unexpected authorized run state")
                seen.add(item_id)
                if item_id==rid:
                    if (raw!=WORKFLOW or item["head_sha"]!=head or item["status"]!="in_progress"
                            or item["display_title"]!="G2B one resilient day check"):
                        stop("current reviewed day recovery not uniquely identifiable")
                else:
                    p,title,expected=PRIOR[item_id]
                    if (raw!=p or item["display_title"]!=title or item["head_sha"]!=expected
                            or item["status"]!="completed" or item["conclusion"]!="failure"
                            or stamp_day(item["run_started_at"])!=DAY):
                        stop("prior independently verified source receipt not matched")
                continue
            if (item["status"]!="completed" or any(stamp_day(item[k])>=DAY
                   for k in ("created_at","updated_at","run_started_at"))):
                stop("other overlapping credential-capable workflow run found")
        if seen!=set(PRIOR)|{rid}:stop("both exact previous receipts and the current one are required")
    except (OSError,ValueError,TypeError,KeyError,AttributeError):
        stop("could not independently prove prior and current run identities")
    print("Accepted prior 5/5 connectivity and matching process receipt; 11 earlier admissions accounted for; no repeated smoke.",flush=True)

def safe_child(receipt):
    from g2b.streams import BUSINESS,STREAMS,process_stream
    ids=set(STREAMS)|{process_stream(b).id for b in BUSINESS}
    sources=receipt.get("service_errors",{})
    errs={k:safe_reason(v) for k,v in sources.items() if k in ids} if isinstance(sources,dict) else {}
    conditional=receipt.get("conditional_process",{})
    aggregate={k:n for k,n in conditional.items() if k in ("finished","returned_empty","pending","blocked")
               and type(n) is int and n>=0} if isinstance(conditional,dict) else {}
    extra=receipt.get("transport_retries")
    valid_extra=type(extra) is int and 0<=extra<=RETRIES
    planned_types=receipt.get("transport_retry_reasons")
    found=None
    if valid_extra and isinstance(planned_types,dict) and set(planned_types)<={"connection_reset","network_timeout"}:
        if all(type(n) is int and 0<=n<=RETRIES for n in planned_types.values()) and sum(planned_types.values())==extra:
            found=planned_types
    return {"service_errors":errs,"conditional_process":aggregate,
            "final_reason":safe_reason(receipt.get("reason")),"extra_transport_attempts":extra if valid_extra else None,
            "admitted_retry_types":found}

def day_bounds(path):
    from g2b.streams import STREAMS
    by={}
    if path.is_file():
        with sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True) as c:
            if c.execute("SELECT 1 FROM sqlite_master WHERE name='collection_state' AND type='table'").fetchone():
                by={k:(n,observed,status) for k,n,observed,status in c.execute(
                    "SELECT stream,expected,observed,status FROM collection_state WHERE cycle='baseline' AND day=?",(SOURCE,))
                    if k in STREAMS}
    totals=[n for n,r,s in by.values() if type(n) is int and n>=0]
    return {"primary_streams_total":len(STREAMS),
            "known_source_totals":len(totals),
            "verified_streams":sum(s=="done" and type(n) is int and n==r for n,r,s in by.values()),
            "minimum_primary_calls_for_day":len(STREAMS)-len(totals)+sum(max(1,(n+99)//100) for n in totals)}

def full_day():
    if any(v for k,v in os.environ.items() if k.startswith("G2B_DRIVE_") or k=="G2B_EXPECT_HEAD"):
        stop("read-only recovery may not carry Drive credentials")
    key=os.getenv("DATA_GO_KR_API_KEY")
    if not key: stop("required procurement key not configured")
    env={k:os.environ[k] for k in ("PATH","HOME","LANG","LC_ALL","TZ","PYTHONPATH") if k in os.environ}
    env.update(DATA_GO_KR_API_KEY=key,
               G2B_DAILY_LIMITS_JSON=json.dumps({k:CAP-SPENT[k] for k in SERVICES}),
               PYTHONDONTWRITEBYTECODE="1")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as work:
        path=Path(work)/"day.db";t=perf_counter();rc=None; raw_receipt={}; typed={}
        cmd=[sys.executable,"-m","g2b","day","--db",str(path),"--date",SOURCE,"--budget","20",
             "--run-budget",str(CAP),"--fail-fast","--transport-retries",str(RETRIES)]
        try:
            r=subprocess.run(cmd,env=env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                             timeout=SECONDS,check=False)
            rc=r.returncode
            if len(r.stdout)<=65536:
                try:
                    report=json.loads(r.stdout)
                    typed=safe_child(report); raw_receipt=report
                    print(json.dumps(typed,sort_keys=True),flush=True)
                except (ValueError,TypeError,AttributeError):pass
        except subprocess.TimeoutExpired:
            print("20-minute hard watchdog stopped the provider-facing run; no further calls.",flush=True)
        usage=counters(path,DAY.isoformat()) if path.is_file() else dict.fromkeys(SERVICES,0)
        print(json.dumps({"elapsed_ms":round((perf_counter()-t)*1000),"attempts":usage,
              "current_total":sum(usage.values()),"today_combined":{k:usage[k]+SPENT[k] for k in SERVICES},
              "core_exit":rc,"coverage_lower_bound":day_bounds(path)},sort_keys=True),flush=True)
        good=path.is_file() and print_day(path,SOURCE)
        if rc!=0 or not good: stop("exact full-day evidence incomplete; temporary DB discarded, no deployment authorization")
        if (type(raw_receipt.get("attempted_calls")) is not int or raw_receipt["attempted_calls"]!=sum(usage.values())
                or typed.get("extra_transport_attempts") is None):
            stop("core transport-attempt receipt does not match its SQLite ledger")
        if sum(usage.values())>CAP or any(usage[k]+SPENT[k]>CAP for k in SERVICES):
            stop("source evidence exceeded the authorized admitted limits")
        print("Verified Dec17 primary source counts and bounded conditional process; aggregate rows: "+
              json.dumps(counts(path),sort_keys=True),flush=True)
        print("Drive untouched; accept day only after independent evidence review.",flush=True)

if __name__=="__main__":
    try:
        context(datetime.now(KST))
        history()
        if sys.argv[1:]==["execute"]: full_day()
        elif sys.argv[1:]!=["check"]: stop("unsupported read-only recovery stage")
    except Problem as e:sys.exit("Resilient day stopped: "+str(e))
    except Exception as e:sys.exit("Resilient day stopped: "+type(e).__name__)

"""Dedicated, holder-only release readiness and one bounded historical checkpoint.
Never downloads, lists, or reports other user files. No raw rows, IDs or hashes in logs.
"""
from datetime import datetime, time, timezone
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request
from .drive import Drive, NoRedirect, Problem, dig, sqlite_ok, build_opener
from .run import END, KST, SERVICES, START, account, counts, counters, enabled, fail, reserve

ABS_BYTES=512*1024*1024
GROWTH_BYTES=64*1024*1024
DISK_RESERVE=2*1024*1024*1024
CALL_BUDGET=40
RUN_SECONDS=900
SYNC_DEADLINE_SECONDS=1200
TOUCH_LIMITS=dict.fromkeys(SERVICES,120)
NAMES={"G2B ops smoke","G2B ops day-check","G2B ops smoke-day"}
STATES={"completed","queued","in_progress","requested","waiting","pending"}
ROLLOUT=("backfill-readiness","first-backfill")
SUMMARY_KEYS=("dates_planned","dates_complete","streams_planned","streams_complete",
              "streams_pending","remaining_pages_lower_bound","streams_unknown_pages",
              "process_planned","process_complete","process_pending","received_pages","received_rows","process_pages")

def parsed_utc(text):
    value=datetime.fromisoformat(text)
    if value.tzinfo is None: fail("GitHub run history timestamp is not absolute")
    return value.astimezone(timezone.utc)

def source_evidence(*, opener=None):
    source=os.getenv("G2B_SOURCE_PREFLIGHT_RUN_ID","")
    token=os.getenv("GH_ACTIONS_READ_TOKEN")
    if not re.fullmatch(r"[0-9]{1,16}",source) or not token:
        fail("exact source validation run proof unavailable")
    req=Request("https://api.github.com/repos/comus93/g2b-data/actions/runs/"+source,
                headers={"Authorization":"Bearer "+token,"Accept":"application/vnd.github+json"})
    try:
        with (opener or build_opener(NoRedirect())).open(req,timeout=25) as r:
            body=r.read(1024*1024+1)
        if len(body)>1024*1024: fail("source run proof exceeds safe receipt limit")
        doc=json.loads(body)
        if not (doc["id"]==int(source) and doc["event"]=="push" and doc["head_branch"]=="main"
                and doc["name"]=="G2B private collector operations" and doc["display_title"]=="G2B ops smoke-day"
                and doc["status"]=="completed" and doc["conclusion"]=="success"
                and parsed_utc(doc["run_started_at"]).astimezone(KST).date().isoformat()==os.environ["G2B_SOURCE_PREFLIGHT_KST_DAY"]):
            fail("approved source run does not match actual whole-day acceptance record")
    except (HTTPError,OSError,ValueError,KeyError,TypeError):
        fail("could not confirm the exact completed source validation run")
    print("Exact independently accepted whole-day Actions run verified.",flush=True)

def no_overlap(now, *, opener=None):
    mid=datetime.combine(now.date(),time.min,KST).astimezone(timezone.utc)
    auth=os.environ.get("GH_ACTIONS_READ_TOKEN")
    if not auth: fail("Actions history authorization missing; no provider calls allowed")
    file=Path(".github/g2b-read-request.json")
    if file.exists():
        obj=json.loads(file.read_text())
        if type(obj) is not dict or not isinstance(obj.get("kst_day"),str):
            fail("cannot verify dated preflight request")
        if obj["kst_day"]>=now.date().isoformat():
            fail("an API preflight request is already dated today or later")
    # Public GitHub Actions history. The GitHub ephemeral token has read-only Actions access.
    url="https://api.github.com/repos/comus93/g2b-data/actions/workflows/g2b-ops.yml/runs?"+urlencode(
         {"branch":"main","per_page":100})
    q=Request(url,headers={"Authorization":"Bearer "+auth,"Accept":"application/vnd.github+json"})
    try:
        with (opener or build_opener(NoRedirect())).open(q,timeout=25) as r:
            blob=r.read(2*1024*1024+1)
        if len(blob)>2*1024*1024: fail("Actions history exceeds safe receipt limit")
        payload=json.loads(blob)
        rows=payload["workflow_runs"]
        if type(rows) is not list or type(payload["total_count"]) is not int or payload["total_count"]!=len(rows) or len(rows)>=100:
            fail("Actions history incomplete")
    except (HTTPError,OSError,ValueError,KeyError,TypeError):
        fail("could not prove source preflight exclusion from Actions history")
    # Check all admitted main runs so even an older stale queued read run blocks.
    for row in rows:
        title=row.get("display_title")
        status=row.get("status")
        event=row.get("event")
        if not isinstance(title,str) or status not in STATES:
            fail("unrecognized workflow run history shape")
        if event=="push" and title!="G2B ops smoke-day":
            fail("unfamiliar authenticated push history")
        if title in NAMES:
            if status!="completed" or any(parsed_utc(row[k])>=mid for k in ("updated_at","created_at","run_started_at")):
                fail("pending or overlapping API preflight in the current KST quota day")
    print("KST read-only provider preflight excluded from this quota day; no parallel writer.",flush=True)

def mark(tag,start,**nums):
    print(json.dumps({"stage":tag,"elapsed_ms":round((perf_counter()-start)*1000),**nums},sort_keys=True),flush=True)

def main_gate(mode,now):
    if (mode not in ROLLOUT or not enabled("G2B_DAY_ACCEPTED") or os.getenv("G2B_INITIAL_ROLLOUT")!=mode
            or os.environ.get("G2B_ROLLOUT_REQUEST_KST_DAY")!=now.date().isoformat()
            or os.getenv("GITHUB_REPOSITORY")!="comus93/g2b-data" or os.getenv("GITHUB_REF")!="refs/heads/main"
            or os.getenv("GITHUB_EVENT_NAME")!="push" or os.getenv("GITHUB_RUN_ATTEMPT")!="1"
            or not re.fullmatch(r"[a-f0-9]{40}",os.getenv("GITHUB_SHA",""))
            or os.getenv("G2B_CHECKED_HEAD")!=os.getenv("GITHUB_SHA")
            or not re.fullmatch(r"[a-f0-9]{40}",os.getenv("G2B_RELEASE_SHA",""))
            or any(enabled("G2B_"+s) for s in ("PREFLIGHT_ENABLED","BOOTSTRAP_APPROVED","MUTATION_APPROVED",
                                               "BACKFILL_ENABLED","SCHEDULE_ENABLED"))):
        fail("reviewed and isolated first backfill rollout gate refused this action")
    accepted_day=datetime.fromisoformat(os.environ.get("G2B_SOURCE_PREFLIGHT_KST_DAY","")).date()
    if accepted_day>now.date() or (mode=="first-backfill" and accepted_day>=now.date()):
        fail("collection forbidden on accepted read-only preflight KST date")
    if mode=="backfill-readiness" and os.getenv("DATA_GO_KR_API_KEY"):
        fail("readiness cannot access procurement credentials")
    if mode=="first-backfill" and (now.replace(hour=23,minute=59,second=59)-now).total_seconds()<1800:
        fail("not enough time in current KST quota day")

def pristine(target,path,meta):
    target.check(meta)
    size=int(meta.get("size",-1))
    if not 512<=size<=65536:
        fail("empty SQLite receipt has an unexpected byte size")
    target.download(path,meta)
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1",uri=True) as db:
        if (db.execute("PRAGMA user_version").fetchone()[0]!=0
                or db.execute("PRAGMA page_count").fetchone()[0]!=1
                or db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None):
            fail("canonical or canary is not structurally pristine SQLite")
    target.require_head(meta)

def ready(path,env=os.environ):
    pair=Drive.configured_pair()
    live,canary=pair["live"],pair["canary"]
    live.check_folder()
    canonical=live.meta()
    live.check(canonical)
    props=canonical.get("appProperties",{})
    if props.get("pendingGood") or props.get("baselineReady")=="true":
        fail("readiness only admits the empty canonical release")
    t=perf_counter(); pristine(live,path,canonical)
    mark("canonical_verified_read_only_before",t,bytes=path.stat().st_size)

    t=perf_counter(); canary.check_folder()
    initial=canary.meta()
    canary.check(initial)
    if initial.get("appProperties",{}).get("pendingGood"):
        fail("previously verified pristine synthetic canary is required")
    probe=path.with_name("synthetic-canary.db")
    clean=path.with_name("original-canary.db")
    pristine(canary,clean,initial)
    shutil.copyfile(clean,probe)
    with sqlite3.connect(probe) as db:
        db.execute("CREATE TABLE g2b_readiness_fixture(k INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO g2b_readiness_fixture VALUES(1)")
    canary.check_folder()
    updated=canary.publish(probe,initial)
    canary.check_folder()
    restored=canary.restore(probe,updated,updated["headRevisionId"])
    canary.assert_same_snapshot(clean,restored)
    mark("release_canary_verified",t,same_id=True,readback=True,rollback=True)

    t=perf_counter(); live.check_folder();live.assert_same_snapshot(path,canonical)
    live.props({"testedSha":env["G2B_RELEASE_SHA"],"testedHead":canonical["headRevisionId"]})
    live.require_head(canonical)
    mark("release_readiness_recorded",t,canonical_bytes_and_head_unchanged=True,procurement_calls=0)

def storage_admit(target,local_path):
    if shutil.disk_usage(local_path.parent).free<DISK_RESERVE+4*ABS_BYTES:
        fail("hosted runner has insufficient verified free disk for SQLite and safe readback")
    reply=target.request("GET","https://www.googleapis.com/drive/v3/about",
                 params={"fields":"storageQuota(limit,usage)"})[2]
    try:
        q=reply["storageQuota"]; remaining=int(q["limit"])-int(q["usage"])
    except (KeyError,TypeError,ValueError):
        fail("Drive free space is not verifiable; no writes or procurement calls")
    if remaining<ABS_BYTES+GROWTH_BYTES:
        fail("Drive quota too small for the approved snapshot cap and rollback margin")

def command(path,args,*,collect=False):
    env={k:os.environ[k] for k in ("PATH","HOME","LANG","LC_ALL","TZ","PYTHONPATH") if k in os.environ}
    if collect:
        if not os.getenv("DATA_GO_KR_API_KEY"): fail("configured procurement key unavailable")
        env["DATA_GO_KR_API_KEY"]=os.environ["DATA_GO_KR_API_KEY"]
        env["G2B_DAILY_LIMITS_JSON"]=os.environ["G2B_EFFECTIVE_DAILY_LIMITS_JSON"]
    env["PYTHONDONTWRITEBYTECODE"]="1"
    cmd=[sys.executable,"-m","g2b",args[0],"--db",str(path),*args[1:]]
    t=perf_counter()
    result=subprocess.run(cmd,env=env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                          timeout=RUN_SECONDS+90 if collect else 100,check=False)
    if len(result.stdout)>65536: fail("core emitted unexpected oversized receipt")
    receipt=json.loads(result.stdout)
    if not isinstance(receipt,dict) or receipt.get("mode")!=args[0]: fail("untrusted core receipt")
    mark("core_"+args[0],t,exit=result.returncode)
    return result.returncode,receipt

def accepted_counts(report):
    if not isinstance(report,dict): fail("core coverage receipt was missing")
    out={k:report[k] for k in SUMMARY_KEYS
         if k in report and type(report[k]) is int and 0<=report[k]<=10**12}
    return out

def bounded_initial(path,now):
    no_overlap(now)
    st=perf_counter()
    d=Drive.from_env("live")
    d.check_folder()
    m=d.meta(); d.check(m)
    app=m.get("appProperties",{})
    if (app.get("testedSha")!=os.environ["G2B_RELEASE_SHA"] or app.get("testedHead")!=m.get("headRevisionId")
            or app.get("pendingGood") or app.get("baselineReady")=="true"):
        fail("release canary proof or pristine canonical state is missing")
    if int(m.get("size",-1))>ABS_BYTES: fail("canonical database is larger than the admitted snapshot size")
    storage_admit(d,path)
    t=perf_counter()
    pristine(d,path,m)
    original_bytes=path.stat().st_size
    mark("canonical_download_checked",t,bytes=path.stat().st_size,sqlite_integrity=True)
    if json.loads(os.environ["G2B_DAILY_LIMITS_JSON"])!=TOUCH_LIMITS:
        fail("initial historical slice restricted to 120 daily attempts per service")
    day=now.date().isoformat()
    t=perf_counter()
    n,old,actual,base=reserve(d,m,path,day,TOUCH_LIMITS,CALL_BUDGET,0)
    mark("daily_quota_reserved",t,run_call_cap=n,per_job_cap=20,per_service_cap=120)
    os.environ["G2B_EFFECTIVE_DAILY_LIMITS_JSON"]=json.dumps(actual)
    try:
        status,result=command(path,["backfill","--start",START,"--end",END,"--budget","20","--run-budget",str(n),
                   "--max-seconds",str(RUN_SECONDS),"--max-growth-bytes",str(GROWTH_BYTES),"--max-db-bytes",str(ABS_BYTES)],collect=True)
    finally:
        os.environ.pop("G2B_EFFECTIVE_DAILY_LIMITS_JSON",None)
    tries=result.get("attempted_calls")
    if type(tries) is int and 0<=tries<=CALL_BUDGET:
        print(json.dumps({"actual_billed_as_attempt":tries},sort_keys=True),flush=True)
    after=counters(path,day)
    used={k:after[k]-old[k] for k in SERVICES}
    if any(x<0 for x in used.values()) or sum(used.values())!=tries:
        fail("reported attempts do not match durable service ledger")
    typed=result.get("reason")
    reasons=("max_reached","run_growth_limit","run_time_limit","volatile_page_reset","run_budget_exhausted","daily_budget_exhausted")
    print(json.dumps({"service_attempts":used,"pause_reason":typed if typed in reasons else None},sort_keys=True),flush=True)
    if status not in (0,75): fail("initial slice failed; valid Drive data not updated and conservative attempt reserve retained")
    if type(tries) is not int or not 0<tries<=n: fail("missing or invalid attempt count; refusing to publish")
    if path.stat().st_size>ABS_BYTES or path.stat().st_size-original_bytes>GROWTH_BYTES:
        fail("candidate exceeds the verified cap; refusing to publish")
    full=status==0
    verify,check=command(path,["verify"]+(["--start",START,"--end",END] if full else []))
    if verify!=0: fail("checkpoint logical validation failed")
    sqlite_ok(path)
    stats,receipt=command(path,["stats","--start",START,"--end",END,"--progress"])
    summary=accepted_counts(receipt.get("backfill_summary"))
    if stats!=0 or summary.get("dates_planned")!=90 or summary.get("streams_planned")!=26*90:
        fail("backfill 90-day / 2340-stream plan evidence is not complete")
    if summary.get("received_pages",0)+summary.get("process_pages",0)<=0:
        fail("no verified page/cursor progress; do not publish a zero-progress checkpoint")
    if perf_counter()-st>SYNC_DEADLINE_SECONDS or datetime.now(KST).date().isoformat()!=day:
        fail("no remaining safe sync window; prior Drive data unchanged")
    d.check_folder()
    t=perf_counter()
    d.require_head(m)
    if dig(path)==m["md5Checksum"]:
        fail("no verifiable progress to publish")
    d.props({"backfillPhase":"checkpoint_incomplete","baselineReady":"false"})
    d.transfer_metrics=[]
    published=d.publish(path,m)
    d.require_head(published)
    mark("checkpoint_upload_readback_verified",t,bytes=path.stat().st_size,sqlite_integrity=True,
         sha256_match=True,same_file_id=True,checks=3,transfers=d.transfer_metrics)
    account(d,path,day,old,actual,base)
    if full: d.props({"backfillPhase":"verified_complete","baselineReady":"true"})
    print(json.dumps({"phase":"verified_complete" if full else "checkpoint_incomplete_not_promoted",
              "coverage":summary,"aggregate_row_counts":counts(path)},sort_keys=True),flush=True)
    if not full: print("Bounded initial checkpoint saved; 90-day completion and both schedules remain OFF.",flush=True)

def main():
    mode=sys.argv[1]
    now=datetime.now(KST)
    main_gate(mode,now)
    source_evidence()
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as temp:
        path=Path(temp)/"g2b.db"
        if mode=="backfill-readiness": ready(path)
        elif mode=="first-backfill": bounded_initial(path,now)
if __name__=="__main__":
    try: main()
    except Problem as e: sys.exit("Rollout stopped: "+str(e))
    except Exception as e: sys.exit("Rollout stopped: "+type(e).__name__)

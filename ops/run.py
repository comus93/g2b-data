"""Gated Actions entry point. No DB, sample row, private file ID or raw child output in logs."""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.parse import urlencode
from zoneinfo import ZoneInfo
from .drive import Drive, Problem, dig, new_db, sqlite_ok

KST=ZoneInfo("Asia/Seoul")
START,END="2026-09-19","2026-12-17"
SERVICES=("bids","awards","contracts","standard","process")
LIVE=("smoke","day-check")
MODES=(*LIVE,"drive-uat","bootstrap","canary","backfill","incremental","rollback")
def fail(msg): raise Problem(msg)
def enabled(name):
    return os.environ.get(name,"")=="true"

def ints():
    try:
        limits=json.loads(os.environ["G2B_DAILY_LIMITS_JSON"])
        budget=int(os.environ["G2B_RUN_BUDGET"])
        if set(limits)!=set(SERVICES) or any(type(x)!=int or x<1 for x in limits.values()) or not 1<=budget<=10000:
            raise ValueError()
    except (KeyError,ValueError,TypeError): fail("set verified service-level daily allowances and per-run budget")
    return limits,budget

def window(now,slot):
    target=now.date()
    times={"morning":(11,17),"evening":(17,17)}
    if slot not in times: fail("choose morning or evening")
    h,m=times[slot]
    at=now.replace(hour=h,minute=m,second=0,microsecond=0)
    if now<at: fail("requested schedule slot is in the future")
    return target.isoformat(),at.isoformat(),target.weekday()==6 and slot=="evening"

def core(args,path,*,limits=None):
    # No Drive secret, GH token or unrelated env propagated to the collector/upstream.
    allow=("PATH","HOME","LANG","LC_ALL","TZ","PYTHONPATH","DATA_GO_KR_API_KEY")
    env={k:os.environ[k] for k in allow if k in os.environ}
    if limits is not None: env["G2B_DAILY_LIMITS_JSON"]=json.dumps(limits)
    env["PYTHONDONTWRITEBYTECODE"]="1"
    cmd=[sys.executable,"-m","g2b",args[0],"--db",str(path),*args[1:]]
    # Child output may contain private records or upstream errors; not public CI output.
    started=perf_counter()
    result=subprocess.run(cmd,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                          stdin=subprocess.DEVNULL,timeout=3300,check=False)
    print("collector mode=%s exit=%d wall_ms=%d" % (args[0],result.returncode,round((perf_counter()-started)*1000)),flush=True)
    return result.returncode

def verify(path,full=False):
    if core(["verify"]+(["--start",START,"--end",END] if full else []),path)!=0: fail("collector integrity/coverage gate failed")
    sqlite_ok(path)

def counters(path,kstday):
    with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as db:
        has=db.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='quota_usage'").fetchone()[0]
        seen=dict(db.execute("SELECT service,attempts FROM quota_usage WHERE kst_day=?",(kstday,))) if has else {}
    if set(seen)-set(SERVICES) or any(type(v)!=int or v<0 for v in seen.values()): fail("unexpected quota ledger")
    return {k:seen.get(k,0) for k in SERVICES}

def counts(path):
    tables=("bids","awards","contracts","contract_parties","contract_history","source_records",
            "procurement_process","collection_state","collection_runs")
    with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as db:
        existing={x[0] for x in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {t:db.execute("SELECT count(*) FROM "+t).fetchone()[0] for t in tables if t in existing}

def progress(path):
    with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as c:
        tables={x[0] for x in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "collection_state" not in tables: return 0
        v=c.execute("SELECT coalesce(sum(observed+(status='done')),0) FROM collection_state WHERE cycle='baseline'").fetchone()[0]
        if "process_queue" in tables: v+=c.execute("SELECT count(*) FROM process_queue WHERE status='done'").fetchone()[0]
        return int(v)
def preflight_slots(mode,now):
    # No Drive needed for sample. Read-only Actions history prevents arbitrary same-day replay.
    # Old-day reruns are refused, so created_at is a stable budget day. No code from event inputs.
    repo=os.environ.get("GITHUB_REPOSITORY",""); run=os.environ.get("GITHUB_RUN_ID","")
    if repo!="comus93/g2b-data" or not run.isdigit(): fail("official repo Actions context required")
    day=now.date(); start=datetime.combine(day,datetime.min.time(),KST).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    first=Path(".github/g2b-first-backfill-request.json")
    if first.exists():
        issued=json.loads(first.read_text())
        if type(issued) is not dict or issued.get("action")!="first-backfill":
            fail("cannot verify first backfill preflight exclusion")
        if date.fromisoformat(issued["kst_day"])>=day:
            fail("an initial backfill was requested in this KST quota day; no API preflight")
    url=f"https://api.github.com/repos/{repo}/actions/workflows/g2b-ops.yml/runs?"+urlencode({"created":">="+start,"per_page":100})
    req=Request(url,headers={"Authorization":"Bearer "+os.environ["GH_ACTIONS_READ_TOKEN"],"Accept":"application/vnd.github+json"})
    try:
        with urlopen(req,timeout=30) as r: response=json.load(r)
    except Exception: fail("unable to verify same-day preflight history")
    runs=response.get("workflow_runs",[])
    if response.get("total_count",101)>100 or not any(str(x.get("id"))==run for x in runs): fail("cannot bound preflight history")
    for x in runs:
        if str(x["id"])!=run and x.get("display_title") in ("G2B ops "+mode,"G2B ops smoke-day"):
            fail("same KST-day preflight already requested; no repeated key consumption")

def prop(d,k,v):
    d.request("PATCH",d.base,data={"appProperties":{k:str(v)}})
    if d.meta().get("appProperties",{}).get(k)!=str(v): fail("Drive app metadata persistence failed")

def reserve(d,original,path,day,limits,run,preflight):
    d.require_head(original)
    p=d.meta().get("appProperties",{}); old=counters(path,day)
    used=[int(i) for i in p["quotaBooked"].split(",")] if p.get("quotaDay")==day else [0]*len(SERVICES)
    if len(used)!=len(SERVICES) or min(used)<0: fail("malformed daily reservation record")
    used=[max(used[i],old[k]) for i,k in enumerate(SERVICES)]
    # Permanently reserve preflight envelope: one smoke (5 max by spec) + one day job.
    # This intentionally under-spends the service cap. For other apps, set a separate allocation.
    room=[limits[k]-preflight-x for k,x in zip(SERVICES,used)]
    if max(room)<=0: fail("KST quota exhausted; retry next day")
    n=min(run,max(room))
    allot={k:min(n,max(0,r)) for k,r in zip(SERVICES,room)}
    # Authorized core cap is prior persisted attempts + new service-specific allowance.
    actual={k:old[k]+v for k,v in allot.items()}
    # Preserve zero allowances. Core must reject/refuse those services without an HTTP call.
    booked=[x+allot[k] for x,k in zip(used,SERVICES)]
    rec={"quotaDay":day,"quotaBooked":",".join(map(str,booked))}
    d.request("PATCH",d.base,data={"appProperties":rec})
    if any(d.meta().get("appProperties",{}).get(k)!=v for k,v in rec.items()): fail("quota reservation not durable")
    return n,old,actual,used

def account(d,path,day,old,actual,base):
    latest=counters(path,day)
    if any(not old[k]<=latest[k]<=actual[k] for k in SERVICES): fail("quota counters inconsistent; reserved balance retained")
    prop(d,"quotaBooked",",".join(str(x+latest[k]-old[k]) for x,k in zip(base,SERVICES)))

# Consent binds this UAT to the separately supplied owner-designated folder.
# Public code stores its digest, not the actual private folder identifier.
UAT_PARENT_SHA256 = "cb04d5e01388aeda639165d521422ac5e1a7bb10147f2397aea96f85d6a25f99"

def drive_uat(path):
    pair=Drive.configured_pair(expected_parent_sha256=UAT_PARENT_SHA256)
    live,canary=pair["live"],pair["canary"]
    new_db(path)
    live.check_folder()
    live.bootstrap_target(path)
    # Never mutate even a project-marked preexisting canary on this one-shot path.
    if canary.bootstrap_target(path) is not None:
        fail("synthetic canary already exists; one-shot mutation not permitted")
    canonical,created=live.initialize(path)
    initial,created_canary=canary.initialize(path)
    if not created_canary: fail("canary was not created by this invocation")
    print("Drive verified: private owner-only parent, canonical SQLite %s, canary fresh."
          % ("created" if created else "verified read-only"),flush=True)

    fixture=path.with_name("canary.db")
    canary.download(fixture,initial)
    with sqlite3.connect(fixture) as db:
        db.execute("CREATE TABLE synthetic_probe(n INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO synthetic_probe VALUES (1)")
    canary.check_folder()
    changed=canary.publish(fixture,initial)
    print("Canary same-ID update, readback digests and SQLite verified.",flush=True)
    canary.check_folder()
    restored=canary.restore(fixture,changed,changed["headRevisionId"])
    canary.assert_same_snapshot(path,restored)
    live.assert_same_snapshot(path,canonical)
    print("Canary exact pinned revision restored; canonical head remained unchanged; no procurement data loaded.",flush=True)

def execute(mode,path,now,slot):
    if mode not in MODES: fail("invalid operator mode")
    if (os.getenv("GITHUB_REPOSITORY")!="comus93/g2b-data" or os.getenv("GITHUB_REF")!="refs/heads/main"
            or os.getenv("GITHUB_RUN_ATTEMPT")!="1" or not re.fullmatch(r"[a-f0-9]{40}",os.getenv("GITHUB_SHA",""))
            or os.getenv("G2B_CHECKED_HEAD")!=os.environ["GITHUB_SHA"] or not re.fullmatch(r"[a-f0-9]{40}",os.getenv("G2B_RELEASE_SHA",""))):
        fail("run from independently reviewed main SHA only; reruns disabled")
    event=os.getenv("GITHUB_EVENT_NAME")
    if event=="schedule" and not ((mode=="incremental" and enabled("G2B_SCHEDULE_ENABLED")) or
                                  (mode=="backfill" and enabled("G2B_BACKFILL_ENABLED"))): fail("schedule is not enabled")
    if event not in ("schedule","workflow_dispatch","push") or (event=="push" and mode not in (*LIVE,"drive-uat")): fail("unsupported event")
    if mode=="drive-uat":
        if (event!="push" or not enabled("G2B_DRIVE_UAT_APPROVED") or not enabled("G2B_DRIVE_UAT_REQUEST")
                or any(enabled("G2B_"+k) for k in ("MUTATION_APPROVED","BOOTSTRAP_APPROVED","SCHEDULE_ENABLED","BACKFILL_ENABLED"))
                or os.getenv("DATA_GO_KR_API_KEY")):
            fail("one-time storage UAT must have explicit approval and no production/API write gates")
        drive_uat(path)
        return
    if mode in LIVE or mode in ("backfill","incremental"):
        if (now.replace(hour=23,minute=59,second=59)-now)<timedelta(minutes=65):
            fail("too close to KST midnight for a bounded quota day")
        limits,run=ints()
        try: pre=int(os.environ["G2B_PREFLIGHT_BUDGET"])
        except (ValueError,KeyError): fail("set preflight budget reservation")
        if not 5<=pre<=100000: fail("invalid preflight ceiling")
    if mode in LIVE:
        from .evidence import print_probe,print_day
        if not enabled("G2B_PREFLIGHT_ENABLED") or event not in ("workflow_dispatch","push"): fail("live preflight not enabled")
        preflight_slots(mode,now)
        n=5 if mode=="smoke" else min(pre,run)
        if min(limits.values())<pre+5: fail("preflight allowance exceeds daily per-service cap")
        day_arg=os.getenv("G2B_TARGET_DAY") or (now.date()-timedelta(days=1)).isoformat()
        chosen=date.fromisoformat(day_arg)
        if not 1<=(now.date()-chosen).days<=7: fail("choose completed KST day within last 7 days")
        date_text=chosen.isoformat()
        status=core(["smoke" if mode=="smoke" else "day","--date",date_text,"--budget","20","--run-budget",str(n)],path,limits={k:n for k in SERVICES})
        complete=print_probe(path,date_text) if mode=="smoke" else (path.is_file() and print_day(path,date_text))
        if status!=0 or not complete: fail("live probe/day incomplete; no release, no retry this KST day")
        if mode=="day-check":
            verify(path); print("verified aggregate rows",json.dumps(counts(path),sort_keys=True))
        return
    if not enabled("G2B_MUTATION_APPROVED"): fail("private Drive mutation not enabled")
    if mode=="bootstrap":
        if not enabled("G2B_BOOTSTRAP_APPROVED"): fail("explicit create-only bootstrap required")
        new_db(path)
        for role in ("canary","live"): Drive.from_env(role).initialize(path)
        print("Exact app-created SQLite targets verified in the configured private folder.")
        return
    if mode=="canary":
        canary=Drive.from_env("canary"); cm=canary.meta();canary.check(cm)
        canary.download(path,cm)
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS test_probe(k INTEGER)")
            db.execute("INSERT INTO test_probe VALUES (1)")
        cm2=canary.publish(path,cm)
        canary.download(path,cm2,rid=cm["headRevisionId"])
        restored=canary.publish(path,cm2)
        if restored.get("md5Checksum")!=cm.get("md5Checksum"): fail("canary restore mismatch")
        d=Drive.from_env("live"); d.check(d.meta())
        prop(d,"testedSha",os.environ["G2B_RELEASE_SHA"])
        print("Private canary update, head re-read, pinned revision restore and hash verified.")
        return
    d=Drive.from_env("live"); original=d.meta();d.check(original)
    if original.get("appProperties",{}).get("testedSha")!=os.environ["G2B_RELEASE_SHA"]:
        fail("run canary against this reviewed release first")
    if mode=="rollback":
        if not os.getenv("G2B_EXPECT_HEAD") or os.environ["G2B_EXPECT_HEAD"]!=original.get("headRevisionId"):
            fail("confirm current Drive revision in private G2B_EXPECT_HEAD before recovery")
        prop(d,"baselineReady","false"); d.restore(path,original,os.environ["G2B_EXPECT_HEAD"])
        print("Restored known-good pinned revision; baseline must be revalidated.")
        return
    if original.get("appProperties",{}).get("pendingGood"): fail("unfinished publish; recover before collection")
    meta=original.get("appProperties",{})
    if mode=="backfill" and event=="schedule":
        if meta.get("baselineReady")=="true":
            print("Historical baseline already verified. No additional collection."); return
        if meta.get("backfillStop")=="true":
            fail("historical continuation stopped; inspect failure and start a fresh manual backfill after correction")
    d.download(path,original)
    before=progress(path) if mode=="backfill" else 0
    if not enabled("G2B_DAY_ACCEPTED"): fail("5-service and complete-day data/coverage must be independently accepted")
    if mode=="incremental" and original.get("appProperties",{}).get("baselineReady")!="true":
        fail("validated 90-day initial baseline required")
    today=now.date().isoformat()
    n,old,actual,base=reserve(d,original,path,today,limits,run,pre+5)
    if mode=="backfill": cmd=["backfill","--start",START,"--end",END]
    else:
        target,asof,sun=window(now,slot)
        cmd=["incremental","--date",target,"--as-of",asof]+(["--reconcile"] if sun else [])
    status=core(cmd+["--budget","20","--run-budget",str(n)],path,limits=actual)
    if status not in (0,75):
        if mode=="backfill": prop(d,"backfillStop","true")
        fail("collector failed; prior DB kept and quota reserve retained")
    verify(path,full=(mode=="backfill" and status==0))
    if d.require_head(original).get("appProperties",{}).get("quotaDay")!=today: fail("budget day changed")
    d.publish(path,original)
    if mode=="backfill":
        stalled=int(meta.get("backfillStalls","0"))+1 if status==75 and progress(path)<=before else 0
        d.props({"backfillStalls":str(stalled),"backfillStop":"true" if stalled>=2 else "false"})
        if status==0: prop(d,"baselineReady","true")
    account(d,path,today,old,actual,base)
    print("phase="+("checked-partial" if status==75 else "complete")+" size="+str(path.stat().st_size)+" aggregate_rows="+json.dumps(counts(path),sort_keys=True))
    if status==75: fail("validated checkpoint saved; unfinished work will resume; this is not a completed collection")

def main():
    p=argparse.ArgumentParser();p.add_argument("mode",choices=MODES);p.add_argument("--slot",choices=["morning","evening"],default="morning")
    args=p.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as work: execute(args.mode,Path(work)/"g2b.db",datetime.now(KST),args.slot)
if __name__=="__main__":
    try: main()
    except Problem as e: sys.exit("G2B operation stopped: "+str(e))
    except Exception as e: sys.exit("G2B operation stopped: "+type(e).__name__)  # never raw provider/child text

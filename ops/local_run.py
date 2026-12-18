"""Bounded only-local Windows/WSL collection. Launch via trusted -I -S -B run_module bootstrap."""
import argparse
import contextlib
from datetime import datetime,time,timedelta
import json
import os
from pathlib import Path
import re
import resource
import signal
import sqlite3
import subprocess
import sys
from threading import Thread
from time import perf_counter,sleep
from .local_common import (DAY,DAY_SEAL,DB,END,KST,MAX_TIME,MIN_GUARD,PILOT_SEAL,SEAL,SERVICES,START,DAYS,
    Stop,atomic_json,deny,disk_guard,json_file,lcheck,lowered_priority,quota_vector,released_paths,
    safe_status,supervised_root,utcstamp,writer)

GIB=1024**3
SUMMARY={"days_total","days_complete","windows_total","windows_complete","windows_pending","windows_invalid",
         "verified_pages","verified_rows","process_windows_total","process_windows_complete"}
NUMS={"attempted_calls","transport_retries","elapsed_ms","wire_ms","sqlite_bytes","raw_bytes","workspace_bytes"}
PLAN={"request","mode","release_sha","quota_kst_day","per_service_caps","prior_external_attempts","run_budget",
      "transport_retries","max_seconds","min_free_bytes","max_workspace_bytes","max_growth_bytes",
      "reviewed_day_sha","reviewed_pilot_sha"}
REASONS={"connection_reset","network_timeout"}

def int_fields(src,allowed):
    if type(src) is not dict:return {}
    return {k:n for k,n in src.items() if k in allowed and type(n) is int and 0<=n<=2**63-1}

def receipt(raw):
    try: v=json.loads(raw)
    except (ValueError,UnicodeError):deny("local core did not emit a bounded aggregate receipt")
    if type(v) is not dict:deny("unexpected local core aggregate receipt structure")
    circ=v.get("service_circuits")
    return {"outcome":safe_status(v.get("outcome")), "reason":safe_status(v.get("reason")),
            **int_fields(v,NUMS),"summary":int_fields(v.get("summary"),SUMMARY),
            "service_attempts":int_fields(v.get("service_attempts"),SERVICES),
            "transport_retry_reasons":int_fields(v.get("transport_retry_reasons"),REASONS),
            "service_circuits":{k:x for k,x in circ.items() if k in SERVICES and isinstance(x,str) and x in REASONS}
                 if type(circ) is dict else {}}

def args_from_plan(p,now):
    if type(p) is not dict or set(p)!=PLAN or p["mode"] not in ("day","backfill"):
        deny("approved local collection plan has the wrong schema")
    if not isinstance(p["request"],str) or not re.fullmatch(r"[a-zA-Z0-9_-]{6,60}",p["request"]):
        deny("invalid one-use local collection plan")
    if p["quota_kst_day"]!=now.date().isoformat():deny("local plan has a stale KST quota date")
    budgets=(("run_budget",1,400),("transport_retries",0,8),("max_seconds",30,MAX_TIME),
             ("min_free_bytes",MIN_GUARD,2**61),("max_workspace_bytes",1,2**61),
             ("max_growth_bytes",1,2**61))
    for k,lo,hi in budgets:
        if type(p[k]) is not int or not lo<=p[k]<=hi:deny("one or more resource/attempt limits are not approved")
    if p["max_growth_bytes"]>p["max_workspace_bytes"] or p["transport_retries"]>p["run_budget"]:
        deny("local growth or retry limit exceeds the reviewed hard cap")
    if p["mode"]=="day" and p["max_workspace_bytes"]>2*GIB:
        deny("representative-day pilot may occupy at most the provisional 2 GiB project envelope")
    for k in ("reviewed_day_sha","reviewed_pilot_sha"):
        if p[k] is not None and (not isinstance(p[k],str) or not re.fullmatch("[0-9a-f]{64}",p[k])):
            deny("invalid independent local approval receipt digest")
    end=datetime.combine(now.date()+timedelta(days=1),time.min,KST)
    if (end-now).total_seconds()<p["max_seconds"]+120:
        deny("hard deadline would exceed the current KST admission day")
    quota_vector(p["per_service_caps"],p["prior_external_attempts"],p["quota_kst_day"])
    return p["per_service_caps"]

def pycmd(project,upstream,args):
    # -I ignores ambient PYTHONPATH. Add only the already authenticated trees.
    script=("import runpy,sys; sys.path[:0]=[" + repr(str(project)) + "," + repr(str(upstream)) +
            "]; runpy.run_module('g2b.local_cli',run_name='__main__')")
    return [sys.executable,"-I","-S","-B","-c",script,*args]

def core_env(limits=None,prior=None,key=None):
    env={k:os.environ[k] for k in ("LANG","LC_ALL","TZ") if k in os.environ}
    if key is not None:env["DATA_GO_KR_API_KEY"]=key
    if limits is not None:env["G2B_DAILY_LIMITS_JSON"]=json.dumps(limits,separators=(",",":"))
    if prior is not None:env["G2B_PRIOR_ATTEMPTS_JSON"]=json.dumps(prior,separators=(",",":"))
    return env

def drain(stream,acc):
    while block:=stream.read(4096):
        space=65537-len(acc)
        if space>0:acc.extend(block[:space])

def process_sample(pid):
    io={}; rss=None
    try:
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            k,v=line.split(":",1)
            if k in {"read_bytes","write_bytes","rchar","wchar"}:io[k]=int(v)
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):rss=int(line.split()[1])*1024
    except (FileNotFoundError,PermissionError,ValueError,OSError):pass
    return io,rss

def run_core(cmd,project,root,p,lock_fd,*,key=None,limits=None,prior=None,collect=False,stop_file=None):
    started=perf_counter()
    before=resource.getrusage(resource.RUSAGE_CHILDREN)
    deadline=started+p["max_seconds"]+45 if collect else started+p["max_seconds"]
    max_rss=0;last_io={};reason=None; pending_stop=None; data=bytearray()
    previous=disk_guard(root,p["min_free_bytes"],p["max_workspace_bytes"])
    proc=subprocess.Popen(cmd,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                          env=core_env(limits,prior,key),cwd=project,start_new_session=True,pass_fds=(lock_fd,))
    del key
    grab=Thread(target=drain,args=(proc.stdout,data),daemon=True);grab.start()
    try:
        while proc.poll() is None:
            io,rss=process_sample(proc.pid)
            if io:last_io=io
            if rss:max_rss=max(max_rss,rss)
            pressure=None
            try:
                present=disk_guard(root,p["min_free_bytes"],p["max_workspace_bytes"])
                if collect and present["workspace_bytes"]-previous["workspace_bytes"]>p["max_growth_bytes"]:
                    pressure="workspace growth pressure"
            except Stop:
                pressure="shared disk headroom or path guard"
            now=perf_counter()
            if pressure and stop_file is not None and pending_stop is None:
                fd=os.open(stop_file,os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,"O_NOFOLLOW",0),0o600)
                with os.fdopen(fd,"w") as mark:
                    mark.write("operator_backpressure\n");mark.flush();os.fsync(mark.fileno())
                pending_stop=now
            if now>=deadline:reason="wall clock guard"
            elif pending_stop is not None and now-pending_stop>=35:reason="backpressure grace elapsed"
            elif pressure and stop_file is None:reason=pressure
            if reason:
                # Abrupt resource shifts can leave an uncommitted raw tail;
                # the next authorized exclusive run must use the locked engine recovery.
                with contextlib.suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGTERM)
                try:proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGKILL)
                break
            sleep(0.35)
    finally:
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGKILL)
        proc.wait();grab.join(timeout=3)
        proc.stdout.close()
    usage=resource.getrusage(resource.RUSAGE_CHILDREN)
    print(json.dumps({"phase":"local_collect" if collect else "local_verify","wall_ms":round((perf_counter()-started)*1000),
             "wsl_child_cpu_ms":round(1000*((usage.ru_utime+usage.ru_stime)-(before.ru_utime+before.ru_stime))),
             "wsl_sampled_peak_rss_bytes":max_rss or None,"wsl_sampled_io":last_io or None,
             "resource_halt":reason,"cooperative_backpressure":pending_stop is not None},sort_keys=True),flush=True)
    end=disk_guard(root,p["min_free_bytes"],p["max_workspace_bytes"])
    if collect and end["workspace_bytes"]-previous["workspace_bytes"]>p["max_growth_bytes"]:
        deny("local workspace grew beyond the approved per-run bound")
    if reason:deny("local worker stopped safely; a fresh approved action must verify/recover its last receipts")
    if len(data)>65536:deny("local core aggregate output exceeded approved length")
    return proc.returncode,receipt(bytes(data))

def use_counts(root,kst,prior=False):
    p=root/DB
    if not p.exists():return dict.fromkeys(SERVICES,0)
    lcheck(p,"file")
    table="local_prior_attempts" if prior else "quota_usage"
    with sqlite3.connect(p.as_uri()+"?mode=ro",uri=True) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone() is None:
            deny("existing SQLite lacks its local provider-attempt ledger")
        rows=dict(db.execute("SELECT service,attempts FROM "+table+" WHERE kst_day=?",(kst,)))
    if any(k not in SERVICES or type(n) is not int or n<0 for k,n in rows.items()):
        deny("invalid local provider-attempt ledger")
    return {k:rows.get(k,0) for k in SERVICES}

def completion(v,days):
    s=v.get("summary",{})
    return (s.get("days_total")==days==s.get("days_complete")
            and s.get("windows_total")==26*days==s.get("windows_complete")
            and s.get("windows_invalid")==0 and s.get("windows_pending")==0
            and "process_windows_total" in s and s["process_windows_total"]==s.get("process_windows_complete")
            and s.get("verified_pages",0)>=26*days)

def prove(cmd,pr,root,p,lock,dates,days):
    status,data=run_core(cmd(pr,["verify","--root",str(root),*dates]),pr[0],root,p,lock)
    if status!=0 or not completion(data,days):
        deny("full local source receipts and raw byte/hash integrity not verified")
    return data

def key_from_pipe():
    data=sys.stdin.buffer.read(2049)
    if len(data)>2048:deny("private credential pipe exceeds expected maximum size")
    try:key=data.rstrip(b"\r\n").decode("ascii")
    except UnicodeDecodeError:deny("private credential input format invalid")
    if not re.fullmatch(r"[A-Za-z0-9%+/_=.-]{16,512}",key):deny("private credential input format invalid")
    return key

def admission_basis(old,old_prior,external,limits):
    if any(old_prior[k]>external[k] or old[k]<old_prior[k] for k in SERVICES):
        deny("reviewed prior admissions cannot reduce the durable counted baseline")
    baseline={k:old[k]+external[k]-old_prior[k] for k in SERVICES}
    if any(baseline[k]>limits[k] for k in SERVICES):
        deny("durable local and external admissions already exceed this approved service cap")
    return baseline

def admitted_delta(after,baseline,limits,run_budget,reported,after_prior,external):
    used={k:after[k]-baseline[k] for k in SERVICES}
    if (any(v<0 for v in used.values()) or sum(used.values())>run_budget
            or after_prior!=external or any(after[k]>limits[k] for k in SERVICES)
            or type(reported) is not int or reported!=sum(used.values())):
        deny("reported local attempt counts do not match durable admission rows")
    return used

def run(root,state,lock,p,limits,pr):
    released=p["release_sha"]
    date_args=["--date",DAY] if p["mode"]=="day" else ["--start",START,"--end",END]
    def cmd(pair,tail):return pycmd(*pair,tail)
    db=root/DB
    observed_before=0
    if p["mode"]=="day":
        if (state/DAY_SEAL).exists():deny("representative day already certified; do not re-read source")
    else:
        dayseal=state/DAY_SEAL
        lcheck(dayseal,"file")
        if p["reviewed_day_sha"] is None:deny("independent representative-day approval missing")
        d=json_file(dayseal,expected_sha=p["reviewed_day_sha"])
        if d.get("date")!=DAY or not completion(d.get("proof",{}),1):
            deny("representative-day receipt does not match full source/raw coverage")
        prove(cmd,pr,root,p,lock,["--date",DAY],1)
        pil=state/PILOT_SEAL
        if pil.exists():
            if p["reviewed_pilot_sha"] is None:deny("expanded cap needs reviewed measurable pilot results")
            prior_pilot=json_file(pil,expected_sha=p["reviewed_pilot_sha"])
            if (prior_pilot.get("start"),prior_pilot.get("end"))!=(START,END):deny("pilot receipt does not match the exact local range")
        elif p["run_budget"]>40:
            deny("initial two-month calibration slice cannot exceed 40 admitted requests")
        a,x=run_core(cmd(pr,["stats","--root",str(root),*date_args]),pr[0],root,p,lock)
        if a not in (0,75):deny("cannot read consistent previous range progress")
        observed_before=x.get("summary",{}).get("verified_pages",0)
    # No previous real collection in this exact root is allowed to debit twice or bypass a narrower new amount.
    day=p["quota_kst_day"]; old=use_counts(root,day); old_prior=use_counts(root,day,prior=True)
    external=p["prior_external_attempts"]
    baseline=admission_basis(old,old_prior,external,limits)
    run_budget=min(p["run_budget"],sum(limits[k]-baseline[k] for k in SERVICES))
    if run_budget<=0:deny("all approved service headroom already used")
    retries=min(p["transport_retries"],run_budget)
    used_dir=lcheck(state/"used","dir")
    stop_file=used_dir/(p["request"]+".stop")
    if stop_file.exists() or stop_file.is_symlink():deny("current backpressure marker already used")
    ready=disk_guard(root,p["min_free_bytes"],p["max_workspace_bytes"])
    atomic_json(used_dir/(p["request"]+".json"),{"utc":utcstamp(),"kst_day":day,"mode":p["mode"],"release_sha":released,
                "run_budget":run_budget,"prior_external_attempts":p["prior_external_attempts"]})
    print(json.dumps({"phase":"before_local_provider","initial_nice":lowered_priority(),"bounded_new_calls":run_budget,
          "durable_admissions_before_prior_update":old,"external_admissions_already_counted":old_prior,
          "requested_external_admissions":external,**ready},sort_keys=True),flush=True)
    scope=[p["mode"],"--root",str(root),*date_args,"--budget","20","--run-budget",str(run_budget),
           "--transport-retries",str(retries),"--max-seconds",str(p["max_seconds"]),
           "--min-free-bytes",str(p["min_free_bytes"]),"--max-workspace-bytes",str(p["max_workspace_bytes"]),
           "--max-growth-bytes",str(p["max_growth_bytes"]),"--stop-file",str(stop_file)]
    rc,report=run_core(cmd(pr,scope),pr[0],root,p,lock,key=key_from_pipe(),limits=limits,
                       prior={"kst_day":day,"attempts":external},collect=True,stop_file=stop_file)
    after=use_counts(root,day)
    after_prior=use_counts(root,day,prior=True)
    used=admitted_delta(after,baseline,limits,run_budget,report.get("attempted_calls"),after_prior,external)
    print(json.dumps({"phase":"after_local_provider","admitted":used,"core_exit":rc,"aggregate":report,
                     **disk_guard(root,p["min_free_bytes"],p["max_workspace_bytes"])},sort_keys=True),flush=True)
    if rc==0:
        days=1 if p["mode"]=="day" else DAYS
        seal=prove(cmd,pr,root,p,lock,date_args,days)
        where=state/(DAY_SEAL if days==1 else SEAL)
        atomic_json(where,{"date":DAY if days==1 else None,"start":DAY if days==1 else START,
                    "end":DAY if days==1 else END,"utc":utcstamp(),"release_sha":released,"proof":seal})
        return 0
    if rc==75 and p["mode"]=="backfill" and not (state/PILOT_SEAL).exists():
        a,x=run_core(cmd(pr,["stats","--root",str(root),*date_args]),pr[0],root,p,lock)
        if a in (0,75) and x.get("summary",{}).get("verified_pages",0)>observed_before:
            atomic_json(state/PILOT_SEAL,{"start":START,"end":END,"utc":utcstamp(),"release_sha":released,"proof":x,"attempts":used})
    if rc==75:return 75
    deny("source response rejected; earlier committed windows retained, none marked complete")

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--plan",required=True)
    parser.add_argument("--plan-sha256",required=True)
    a=parser.parse_args()
    root=supervised_root()
    lowered_priority()
    plan=Path(a.plan)
    if plan.parent!=root/"state"/"plans" or not re.fullmatch("[a-zA-Z0-9_-]+[.]json",plan.name):
        deny("approved plan must be in the exact native-protected plans directory")
    os.umask(0o077)
    with writer(root) as (state,lock):
        if not re.fullmatch("[0-9a-f]{64}",a.plan_sha256):deny("exact native-reviewed plan digest required")
        p=json_file(plan,expected_sha=a.plan_sha256)
        limits=args_from_plan(p,datetime.now(KST))
        if plan.stem!=p["request"]:deny("approved plan filename and unique request differ")
        pr=released_paths(p["release_sha"])
        return run(root,state,lock,p,limits,pr)

if __name__=="__main__":
    try:sys.exit(main())
    except Stop as e:sys.exit("Local g2b stopped: "+str(e))
    except Exception as e:sys.exit("Local g2b stopped: "+type(e).__name__)

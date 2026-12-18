"""Resolve checked-in, independently reviewed rollout policy on default branch. No credentials."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

BOOLS=("preflight_enabled","day_accepted","bootstrap_approved","mutation_approved","schedule_enabled","backfill_enabled")
UAT_REQUEST=".github/g2b-drive-uat-request.json"
ROLLOUT={"backfill-readiness":".github/g2b-backfill-readiness-request.json",
         "first-backfill":".github/g2b-first-backfill-request.json"}
ROLLOUT_KEYS={"backfill_readiness_approved","first_backfill_approved","source_preflight_kst_day","source_preflight_run_id","source_day_receipt"}
def utc_today():
    return datetime.now(ZoneInfo("Asia/Seoul")).date()
def ghwrite(name,value,file):
    if "\n" in value or "\r" in value: raise ValueError("multiline configuration forbidden")
    with open(file,"a",encoding="utf-8") as out: print(f"{name}={value}",file=out)
def invoke(event,mode,slot):
    p=json.loads(Path(".github/g2b-policy.json").read_text())
    if set(p)-({"drive_uat_approved"}|ROLLOUT_KEYS)!={"reviewed_implementation","daily_limits","run_budget","preflight_budget","backfill_until_kst",*BOOLS}: raise ValueError("policy schema")
    if type(p.get("drive_uat_approved",False))!=bool: raise ValueError("Drive UAT gate must be boolean")
    if not all(type(p[k])==bool for k in BOOLS): raise ValueError("boolean policy values")
    if not all(type(p.get(k,False)) is bool for k in ("backfill_readiness_approved","first_backfill_approved")):
        raise ValueError("initial rollout gates must be booleans")
    if p.get("backfill_readiness_approved",False) and p.get("first_backfill_approved",False):
        raise ValueError("readiness and first backfill may not be armed together")
    if p["preflight_enabled"] and (p["backfill_enabled"] or p["schedule_enabled"] or
            p.get("backfill_readiness_approved",False) or p.get("first_backfill_approved",False)):
        raise ValueError("read-only preflight may not overlap a production rollout")
    if p["backfill_enabled"] and p["schedule_enabled"]: raise ValueError("backfill and routine scheduling mutually exclusive")
    if p["backfill_enabled"]:
        if not p["day_accepted"] or not p["mutation_approved"]: raise ValueError("backfill requires audited day and mutation gates")
        expiry=date.fromisoformat(p["backfill_until_kst"])
        if datetime.now(ZoneInfo("Asia/Seoul")).date()>expiry:
            raise ValueError("bounded initial backfill deadline passed; inspect evidence before renewing")
    if event=="schedule" and not (p["schedule_enabled"] or p["backfill_enabled"]): return False
    if event=="schedule":
        ghwrite("G2B_SCHEDULE_MODE","backfill" if p["backfill_enabled"] else "incremental",os.environ["GITHUB_ENV"])
    if mode in ROLLOUT:
        key="backfill_readiness_approved" if mode=="backfill-readiness" else "first_backfill_approved"
        if (event!="push" or os.environ.get("GITHUB_RUN_ATTEMPT")!="1" or not p.get(key,False)
                or not p["day_accepted"]
                or any(p.get(k,False) for k in ("preflight_enabled","bootstrap_approved","mutation_approved",
                                               "backfill_enabled","schedule_enabled","drive_uat_approved"))):
            raise ValueError("one-time rollout must be separately approved, audited and isolated")
        today=utc_today()
        approved_day=date.fromisoformat(p["source_preflight_kst_day"])
        source_run=p["source_preflight_run_id"]
        sealed=p["source_day_receipt"]
        if source_run!=50224947229 or approved_day.isoformat()!="2026-12-18" or approved_day>today:
            raise ValueError("only the independently confirmed r05 5/5 source run is eligible")
        if (type(sealed) is not dict or set(sealed)!={"source_day","run_id","head_sha","attempts"}
                or sealed["source_day"]!="2026-12-17" or type(sealed["run_id"]) is not int
                or not 0<sealed["run_id"]<10**16 or sealed["run_id"] in (50193701184,50224947229)
                or not re.fullmatch("[a-f0-9]{40}",str(sealed["head_sha"]))):
            raise ValueError("missing independently verified exact r06 day receipt")
        attempts=sealed["attempts"]
        pri={"bids":4,"awards":2,"contracts":2,"standard":2,"process":1}
        if (type(attempts) is not dict or set(attempts)!=set(pri)
                or any(type(attempts[k]) is not int or not 0<=attempts[k]<=500-pri[k] for k in pri)
                or not 26<=sum(attempts.values())<=500):
            raise ValueError("invalid verified r06 per-service admissions")
        name=ROLLOUT[mode]
        req=json.loads(Path(name).read_text())
        if req!={"kst_day":today.isoformat(),"action":mode}:
            raise ValueError("invalid or stale one-time rollout request")
        hits=subprocess.check_output(["git","rev-list","--count","HEAD","--",name],text=True).strip()
        if hits!="1": raise ValueError("one-time rollout request must be its first historical commit")
        ghwrite("G2B_INITIAL_ROLLOUT",mode,os.environ["GITHUB_ENV"])
        ghwrite("G2B_ROLLOUT_REQUEST_KST_DAY",today.isoformat(),os.environ["GITHUB_ENV"])
        ghwrite("G2B_SOURCE_PREFLIGHT_KST_DAY",approved_day.isoformat(),os.environ["GITHUB_ENV"])
        ghwrite("G2B_SOURCE_PREFLIGHT_RUN_ID",str(source_run),os.environ["GITHUB_ENV"])
        ghwrite("G2B_SOURCE_DAY_RECEIPT_JSON",json.dumps(sealed,separators=(",",":")),os.environ["GITHUB_ENV"])
    elif mode=="drive-uat":
        if (event!="push" or os.environ.get("GITHUB_RUN_ATTEMPT")!="1"
                or not p.get("drive_uat_approved",False)
                or any(p[k] for k in ("bootstrap_approved","mutation_approved","schedule_enabled","backfill_enabled"))):
            raise ValueError("Drive UAT requires separate approval with all production mutation gates off")
        today=datetime.now(ZoneInfo("Asia/Seoul")).date().isoformat()
        if json.loads(Path(UAT_REQUEST).read_text())!={"kst_day":today,"action":"drive-uat"}:
            raise ValueError("invalid or stale Drive UAT request")
        hits=subprocess.check_output(["git","rev-list","--count","HEAD","--",UAT_REQUEST],text=True).strip()
        if hits!="1": raise ValueError("Drive UAT request must be its first historical commit")
        ghwrite("G2B_DRIVE_UAT_APPROVED","true",os.environ["GITHUB_ENV"])
        ghwrite("G2B_DRIVE_UAT_REQUEST","true",os.environ["GITHUB_ENV"])
    elif event=="push":
        request=json.loads(Path(".github/g2b-read-request.json").read_text())
        today=datetime.now(ZoneInfo("Asia/Seoul")).date()
        if set(request)-{"kst_day","action","target_day"} or request.get("kst_day")!=today.isoformat() or request.get("action")!="smoke-then-day":
            raise ValueError("stale or unrecognized read-only request")
        if "target_day" in request:
            target=date.fromisoformat(request["target_day"])
            if not 1<=(today-target).days<=7: raise ValueError("not a recent completed day")
            ghwrite("G2B_TARGET_DAY",target.isoformat(),os.environ["GITHUB_ENV"])
    sha=p["reviewed_implementation"]
    if not isinstance(sha,str) or not re.fullmatch("[a-f0-9]{40}",sha): raise ValueError("no reviewed code release")
    subprocess.run(["git","merge-base","--is-ancestor",sha,"HEAD"],check=True)
    # Config/requests and Markdown are non-executable; changes to any code, dependency,
    # workflow or other implementation file require explicit fresh review and canary.
    subprocess.run(["git","diff","--quiet",sha,"HEAD","--",".",":(exclude,glob)**/*.md",
                    ":(exclude,glob)*.md",":(exclude).github/g2b-policy.json",":(exclude).github/g2b-read-request.json",":(exclude)"+UAT_REQUEST,*[":(exclude)"+n for n in ROLLOUT.values()]],check=True)
    env=os.environ["GITHUB_ENV"]
    for k in BOOLS: ghwrite("G2B_"+k.upper(),str(p[k]).lower(),env)
    for k in ("run_budget","preflight_budget"):
        if p[k] is not None:
            if type(p[k])!=int: raise ValueError("integer budget required")
            ghwrite("G2B_"+k.upper(),str(p[k]),env)
    if p["daily_limits"] is not None:
        if not isinstance(p["daily_limits"],dict): raise ValueError("service limits object required")
        ghwrite("G2B_DAILY_LIMITS_JSON",json.dumps(p["daily_limits"],separators=(",",":")),env)
    ghwrite("G2B_RELEASE_SHA",sha,env);ghwrite("G2B_CHECKED_HEAD",os.environ["GITHUB_SHA"],env)
    return True
if __name__=="__main__":
    try: ghwrite("run","true" if invoke(os.environ["GITHUB_EVENT_NAME"],os.getenv("MODE"),os.getenv("SLOT")) else "false",os.environ["GITHUB_OUTPUT"])
    except Exception: sys.exit("Rollout policy/review is invalid; stop without credentials. See docs/drive-operations.md.")

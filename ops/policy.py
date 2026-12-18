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
def ghwrite(name,value,file):
    if "\n" in value or "\r" in value: raise ValueError("multiline configuration forbidden")
    with open(file,"a",encoding="utf-8") as out: print(f"{name}={value}",file=out)
def invoke(event,mode,slot):
    p=json.loads(Path(".github/g2b-policy.json").read_text())
    if set(p)!={"reviewed_implementation","daily_limits","run_budget","preflight_budget","backfill_until_kst",*BOOLS}: raise ValueError("policy schema")
    if not all(type(p[k])==bool for k in BOOLS): raise ValueError("boolean policy values")
    if p["backfill_enabled"] and p["schedule_enabled"]: raise ValueError("backfill and routine scheduling mutually exclusive")
    if p["backfill_enabled"]:
        if not p["day_accepted"] or not p["mutation_approved"]: raise ValueError("backfill requires audited day and mutation gates")
        expiry=date.fromisoformat(p["backfill_until_kst"])
        if datetime.now(ZoneInfo("Asia/Seoul")).date()>expiry:
            raise ValueError("bounded initial backfill deadline passed; inspect evidence before renewing")
    if event=="schedule" and not (p["schedule_enabled"] or p["backfill_enabled"]): return False
    if event=="schedule":
        ghwrite("G2B_SCHEDULE_MODE","backfill" if p["backfill_enabled"] else "incremental",os.environ["GITHUB_ENV"])
    if event=="push":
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
                    ":(exclude,glob)*.md",":(exclude).github/g2b-policy.json",":(exclude).github/g2b-read-request.json"],check=True)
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

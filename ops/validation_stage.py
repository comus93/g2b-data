"""One exact private completed-day staging file; never reads/writes production g2b.db."""
from datetime import date,datetime,time,timedelta,timezone
import json
import os
from pathlib import Path
import re
import resource
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter
from urllib.parse import urlencode
from urllib.request import Request,build_opener
from .drive import API,Drive,NoRedirect,Problem,new_db,opaque,sqlite_ok
from .run import KST,SERVICES,UAT_PARENT_SHA256,account,counters,reserve

SOURCE="2026-12-17"
AUTH_DAY="2026-12-18"
REPO="comus93/g2b-data"
FILE_NAME="g2b-verify-20261217.sqlite"
MAX_CALLS=240
DAILY_LIMIT=500
ABS_BYTES=512*1024*1024
GROWTH=64*1024*1024
MODES={"prepare-validation":".github/g2b-validation-prepare-request.json",
       "collect-validation":".github/g2b-validation-collect-request.json"}
COLLECT_WF=".github/workflows/g2b-validation-collect.yml"
OLD=".github/workflows/g2b-ops.yml"
KNOWN={
    50193701184:(OLD,"G2B ops smoke-day","d16b9822df0b78a55bde331e8f261e85fb9d3052"),
    50224947229:(".github/workflows/g2b-source-retry.yml","G2B one source retry","18811612282ddc234abbec33349d21de79596bcc"),
    50226730599:(".github/workflows/g2b-resilient-day.yml","G2B one resilient day check","5418d513846f76aea33ea3a164562a6d254ffeb1"),
}
KEY_PATHS={COLLECT_WF,".github/workflows/smoke.yml",".github/workflows/g2b-first-backfill.yml",
           *(row[0] for row in KNOWN.values())}
PREVIOUS={"bids":6,"awards":2,"contracts":2,"standard":2,"process":1}

def stop(msg):raise Problem(msg)

class ValidationDrive(Drive):
    def __init__(self,token,fileid,parent):
        super().__init__(token,fileid,parent,"canary")
        self.role="validation"
        self.name=FILE_NAME

def resources():
    pair=Drive.configured_pair(expected_parent_sha256=UAT_PARENT_SHA256)
    canary=pair["canary"];canary.check_folder()
    m=canary.meta();canary.check(m)
    if m.get("appProperties",{}).get("pendingGood"): stop("synthetic canary has unresolved recovery state")
    return pair["live"].id,canary,m

def registry_target(live_id,canary,m):
    prop=m.get("appProperties",{})
    rid=prop.get("validationFileId")
    if not rid: return None
    if prop.get("validationSourceDay")!=SOURCE or rid in (live_id,canary.id,canary.parent):
        stop("validation registry is not tied to the reserved distinct date/role ID")
    return ValidationDrive(canary.token,opaque(rid),canary.parent)

def prepare(path,request):
    if os.getenv("DATA_GO_KR_API_KEY"):stop("prepare cannot carry a procurement token")
    live_id,canary,head=resources()
    d=registry_target(live_id,canary,head)
    if d is None:
        ids=canary.request("GET",API+"/generateIds",params={"count":1,"space":"drive","type":"files"})[2].get("ids")
        if not isinstance(ids,list) or len(ids)!=1 or not isinstance(ids[0],str):
            stop("Drive did not supply precisely one preallocated binary file ID")
        rid=opaque(ids[0])
        if rid in (live_id,canary.id,canary.parent):stop("reserved validation ID aliases a protected target")
        canary.require_head(head)
        canary.props({"validationFileId":rid,"validationSourceDay":SOURCE,
                      "validationRegistryPhase":"reserved"})
        head=canary.require_head(head)
        d=registry_target(live_id,canary,head)
    if head.get("appProperties",{}).get("validationRegistryPhase")=="ready":
        stop("this validation registry was already initialized")
    new_db(path)
    snap,created=d.initialize(path)
    d.props({"validationPhase":"prepared","validationSourceDay":SOURCE,
             "validationRelease":request["reviewed_implementation"]})
    d.require_head(snap)
    canary.require_head(head)
    canary.props({"validationRegistryPhase":"ready"})
    canary.require_head(head)
    print(json.dumps({"stage":"validation_scratch_ready","created":created,
                      "sqlite_bytes":path.stat().st_size,"existing_canary_head_unchanged":True,
                      "production_accessed":False},sort_keys=True),flush=True)

def context(mode,now):
    if (mode not in MODES or os.getenv("GITHUB_REPOSITORY")!=REPO or os.getenv("GITHUB_REF")!="refs/heads/main"
            or os.getenv("GITHUB_EVENT_NAME")!="push" or os.getenv("GITHUB_RUN_ATTEMPT")!="1"):
        stop("validation staging is allowed only from reviewed main push")
    name=MODES[mode]
    obj=json.loads(Path(name).read_text())
    if type(obj) is not dict:stop("validation request schema invalid")
    sha=obj.get("reviewed_implementation")
    expected={"action":mode,"source_day":SOURCE,"kst_day":now.date().isoformat(),
              "reviewed_implementation":sha}
    if not isinstance(sha,str) or not re.fullmatch("[0-9a-f]{40}",sha):
        stop("reviewed validation implementation SHA missing")
    if mode=="collect-validation":
        budget=obj.get("run_budget"); retries=obj.get("transport_retries"); slot=obj.get("slot")
        if (type(budget) is not int or not 1<=budget<=MAX_CALLS
                or type(retries) is not int or not 0<=retries<=8 or retries>budget
                or slot not in ("morning","evening")):
            stop("validation slot, provider request budget or transport retries not approved")
        seq=now.hour*60+now.minute
        if not ((slot=="morning" and 677<=seq<1037) or (slot=="evening" and 1037<=seq<1410)):
            stop("outside the exact approved KST validation slot")
        expected|={"run_budget":budget,"transport_retries":retries,"slot":slot}
    if obj!=expected:stop("validation request targets another date, action or extra options")
    if mode=="prepare-validation":
        if subprocess.check_output(["git","rev-list","--count","HEAD","--",name],text=True).strip()!="1":
            stop("only first historical prepare request is allowed")
    else:
        # New collection may be deliberately requested per slot; never reuse an old request on a different push.
        changed=subprocess.check_output(["git","diff-tree","--no-commit-id","--name-only","-r","HEAD^","HEAD","--",name],text=True).strip()
        if changed!=name:stop("collection request must be the exact triggering commit")
    subprocess.run(["git","merge-base","--is-ancestor",sha,"HEAD"],check=True,stdout=subprocess.DEVNULL)
    subprocess.run(["git","diff","--quiet",sha,"HEAD","--",".",*[":(exclude)"+v for v in MODES.values()]],check=True)
    return obj

def canonical_path(path):
    base,sep,ref=path.partition("@")
    if base in KEY_PATHS and sep and ref not in ("main","refs/heads/main"):
        stop("credential-capable workflow has unexpected ref")
    return base

def local_day(stamp):
    n=datetime.fromisoformat(stamp)
    if n.tzinfo is None: stop("unknown timezone for Actions receipt")
    return n.astimezone(KST).date()

class History:
    def __init__(self,opener=None):
        self.token=os.getenv("GH_ACTIONS_READ_TOKEN")
        if not self.token:stop("Actions read receipt missing")
        self.http=opener or build_opener(NoRedirect())
    def get(self,path):
        req=Request("https://api.github.com/repos/"+REPO+"/actions/"+path,
                    headers={"Authorization":"Bearer "+self.token,"Accept":"application/vnd.github+json"})
        with self.http.open(req,timeout=20) as r: raw=r.read(2*1024*1024+1)
        if len(raw)>2*1024*1024:stop("Actions receipt exceeded size bound")
        return json.loads(raw)
    def known(self,row,i):
        path,title,head=KNOWN[i]
        if not (row["id"]==i and canonical_path(row["path"])==path and row["display_title"]==title and row["head_sha"]==head
                and row["head_branch"]=="main" and row["event"]=="push" and row["run_attempt"]==1
                and row["status"]=="completed" and row["conclusion"]=="failure"
                and local_day(row["run_started_at"]).isoformat()==AUTH_DAY):
            stop("exact earlier credentialed source run not confirmed")
    def skipped_legacy(self,row):
        if canonical_path(row["path"])!=OLD or row["event"]!="schedule" or row["status"]!="completed":return False
        jobs=self.get("runs/"+str(row["id"])+"/jobs").get("jobs",[])
        if len(jobs)!=1 or jobs[0].get("name")!="operate":return False
        if jobs[0].get("conclusion")=="skipped":return True
        return [q.get("conclusion") for q in jobs[0].get("steps",[])
                if q.get("name")=="Run selected bounded stage (no raw logs or artifacts)"]==["skipped"]

def history(now,registry=None,history_client=None):
    today=now.date()
    h=history_client or History()
    if today<date.fromisoformat(AUTH_DAY):stop("no valid earlier approved five-service receipt")
    for i in KNOWN:h.known(h.get("runs/"+str(i)),i)
    if registry is None:return None  # pre-auth check; full overlap validation needs private prior stage ledger
    curr=int(os.environ["GITHUB_RUN_ID"]); sha=os.environ["GITHUB_SHA"]
    if curr in KNOWN or not re.fullmatch("[a-f0-9]{40}",sha):stop("invalid current validation run identity")
    last=registry.get("validationSlotRun","")
    last_sha=registry.get("validationSlotGithubHead","")
    lo=(datetime.combine(today,time.min,KST)-timedelta(days=1)).astimezone(timezone.utc)
    result=h.get("runs?"+urlencode({"branch":"main","per_page":100,"created":">="+lo.strftime("%Y-%m-%dT%H:%M:%SZ")}))
    runs=result["workflow_runs"]
    if type(runs) is not list or result["total_count"]!=len(runs) or len(runs)>=100:stop("incomplete Actions history")
    seen=set()
    for row in runs:
        path=canonical_path(row["path"])
        if path not in KEY_PATHS:continue
        i=row["id"]
        if i in seen:stop("duplicate Actions evidence")
        seen.add(i)
        if i in KNOWN:h.known(row,i)
        elif i==curr:
            if not (path==COLLECT_WF and row["head_branch"]=="main" and row["head_sha"]==sha
                    and row["event"]=="push" and row["status"]=="in_progress" and row["run_attempt"]==1):
                stop("current validation run not uniquely identified")
        elif str(i)==last and last_sha==row["head_sha"]:
            if not (path==COLLECT_WF and row["head_branch"]=="main" and row["event"]=="push"
                    and row["status"]=="completed" and row["run_attempt"]==1):
                stop("previous validation slot not sealed in Actions history")
        elif (row["status"]!="completed" or any(local_day(row[k])>=today for k in
               ("created_at","updated_at","run_started_at"))):
            if not h.skipped_legacy(row):stop("unknown or unfinished credential-capable run prevents quota certification")
    if curr not in seen or (today.isoformat()==AUTH_DAY and not set(KNOWN)<=seen):
        stop("known prior and current quota-day evidence was not complete")
    return PREVIOUS.copy() if today.isoformat()==AUTH_DAY else dict.fromkeys(SERVICES,0)

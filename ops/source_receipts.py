"""Verification of the exact two source evidence workflows, never provider requests."""
from datetime import date,datetime,timedelta,timezone
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import urlencode
from urllib.request import Request,build_opener
from .drive import NoRedirect,Problem
from .run import KST,SERVICES

KST_RECEIPT_DAY="2026-12-18"
SOURCE_DAY="2026-12-17"
REPO="comus93/g2b-data"
PROBE_ID=50224947229
PROBE_COMMIT="18811612282ddc234abbec33349d21de79596bcc"
ORIGINAL_ID=50193701184
ORIGINAL_COMMIT="d16b9822df0b78a55bde331e8f261e85fb9d3052"
LEGACY=".github/workflows/g2b-ops.yml"
PROBE_WORKFLOW=".github/workflows/g2b-source-retry.yml"
DAY_WORKFLOW=".github/workflows/g2b-resilient-day.yml"
FIRST_WORKFLOW=".github/workflows/g2b-first-backfill.yml"
DAY_NONCE=".github/g2b-resilient-day-request.json"
GUARDED={LEGACY,PROBE_WORKFLOW,DAY_WORKFLOW,FIRST_WORKFLOW,".github/workflows/smoke.yml"}
PREVIOUS={"bids":4,"awards":2,"contracts":2,"standard":2,"process":1}
POLICY_CAP=500

def bad(msg):raise Problem(msg)
def normalized_path(value):
    base,sep,ref=value.partition("@")
    if base in GUARDED and sep and ref not in ("main","refs/heads/main"):
        bad("source workflow history has an unexpected ref")
    return base
def check_counts(attempts):
    if (not isinstance(attempts,dict) or set(attempts)!=set(SERVICES)
            or any(type(n) is not int or not 0<=n<=POLICY_CAP for n in attempts.values())
            or not 26<=sum(attempts.values())<=POLICY_CAP
            or any(attempts[k]+PREVIOUS[k]>POLICY_CAP for k in SERVICES)
            or any(not attempts[k] for k in ("bids","awards","contracts","standard"))):
        bad("independently verified day-attempt receipt has an invalid shape or exceeds the cap")
    return attempts
def normalize_receipt(receipt):
    if (not isinstance(receipt,dict) or set(receipt)!={"run_id","head_sha","attempts","source_day"}
            or type(receipt["run_id"]) is not int or not 0<receipt["run_id"]<10**16
            or receipt["run_id"] in (PROBE_ID,ORIGINAL_ID) or not isinstance(receipt["head_sha"],str)
            or not re.fullmatch(r"[0-9a-f]{40}",receipt["head_sha"]) or receipt["source_day"]!=SOURCE_DAY):
        bad("exact reviewed whole-day receipt is incomplete")
    check_counts(receipt["attempts"])
    return receipt

def timed(value):
    ts=datetime.fromisoformat(value)
    if ts.tzinfo is None:bad("source workflow timestamp is not absolute")
    return ts.astimezone(KST)

class Github:
    def __init__(self,opener=None):
        self.token=os.getenv("GH_ACTIONS_READ_TOKEN")
        if not self.token:bad("Actions metadata proof unavailable")
        self.opener=opener or build_opener(NoRedirect())
    def get(self,route,max_bytes=2*1024*1024):
        if not route.startswith("/actions/"):bad("unexpected Actions metadata route")
        q=Request("https://api.github.com/repos/"+REPO+route,
                  headers={"Authorization":"Bearer "+self.token,"Accept":"application/vnd.github+json"})
        try:
            with self.opener.open(q,timeout=25) as r: data=r.read(max_bytes+1)
            if len(data)>max_bytes:bad("Actions metadata exceeds evidence size bound")
            return json.loads(data)
        except (OSError,ValueError,TypeError,KeyError):bad("Actions evidence request failed")
    def run(self,rid):
        return self.get("/actions/runs/"+str(rid))
    def skipped_legacy_source(self,row):
        if (normalized_path(row["path"])!=LEGACY or not row["status"]=="completed"
                or row["event"]!="schedule" or not isinstance(row["id"],int)):
            return False
        out=self.get("/actions/runs/"+str(row["id"])+"/jobs")
        jobs=out.get("jobs")
        if not isinstance(jobs,list) or out.get("total_count")!=1 or len(jobs)!=1:
            return False
        job=jobs[0]
        if job.get("name")!="operate":return False
        if job.get("conclusion")=="skipped":return True
        names=[s["conclusion"] for s in job.get("steps",[])
               if s.get("name")=="Run selected bounded stage (no raw logs or artifacts)"]
        return names==["skipped"]

def verify_run(row,rid,head,wf,title,conclusion):
    if (row.get("id")!=rid or normalized_path(row["path"])!=wf or row.get("head_sha")!=head
            or row.get("head_branch")!="main" or row.get("event")!="push" or row.get("run_attempt")!=1
            or row.get("display_title")!=title or row.get("status")!="completed"
            or row.get("conclusion")!=conclusion or timed(row["run_started_at"]).date().isoformat()!=KST_RECEIPT_DAY):
        bad("independent source run does not match its immutable sealed evidence")

def verify_source_receipts(receipt,github=None):
    r=normalize_receipt(receipt); github=github or Github()
    verify_run(github.run(PROBE_ID),PROBE_ID,PROBE_COMMIT,PROBE_WORKFLOW,"G2B one source retry","failure")
    verify_run(github.run(r["run_id"]),r["run_id"],r["head_sha"],DAY_WORKFLOW,"G2B one resilient day check","success")
    # The failed probe job is expected: its independently inspected first stage was 5/5,
    # then the next stage reset at bid page 2. Pin its exact fully sealed run+head.
    # Never accept a different successful workflow or a different target date.
    subprocess.run(["git","merge-base","--is-ancestor",r["head_sha"],"HEAD"],check=True,stdout=subprocess.DEVNULL)
    q=json.loads(subprocess.check_output(["git","show",r["head_sha"]+":"+DAY_NONCE],text=True))
    if (q.get("action")!="one-resilient-day-check" or q.get("source_day")!=SOURCE_DAY
            or q.get("kst_day")!=KST_RECEIPT_DAY or q.get("probe_run_id")!=PROBE_ID):
        bad("whole-day run resolved to an unexpected checked-in target or probe")
    print("Exact reviewed r05 connectivity and r06 completed-day proof verified.",flush=True)
    return r

def permit_first(now,receipt,github=None):
    github=github or Github(); r=normalize_receipt(receipt)
    today=now.date()
    validated=date.fromisoformat(KST_RECEIPT_DAY)
    if today<validated:bad("the reviewed source day cannot be in the future")
    current_id=int(os.environ["GITHUB_RUN_ID"])
    head=os.environ["GITHUB_SHA"]
    if not re.fullmatch("[0-9a-f]{40}",head) or current_id in (ORIGINAL_ID,PROBE_ID,r["run_id"]):
        bad("current first-pilot Actions run identity invalid")
    horizon=(datetime.combine(today,datetime.min.time(),KST)-timedelta(days=1)).astimezone(timezone.utc)
    rows=github.get("/actions/runs?"+urlencode({"branch":"main","per_page":100,
                                  "created":">="+horizon.strftime("%Y-%m-%dT%H:%M:%SZ")}))
    total=rows.get("total_count"); entries=rows.get("workflow_runs")
    if not isinstance(entries,list) or type(total) is not int or total!=len(entries) or total>=100:
        bad("Actions history cannot rule out further key usage")
    seen=set()
    for row in entries:
        wf=normalized_path(row["path"])
        if wf not in GUARDED:continue
        rid=row["id"]
        if rid in seen:bad("duplicate guarded workflow receipt")
        seen.add(rid)
        if rid==ORIGINAL_ID:
            verify_run(row,rid,ORIGINAL_COMMIT,LEGACY,"G2B ops smoke-day","failure")
        elif rid==PROBE_ID:
            verify_run(row,rid,PROBE_COMMIT,PROBE_WORKFLOW,"G2B one source retry","failure")
        elif rid==r["run_id"]:
            verify_run(row,rid,r["head_sha"],DAY_WORKFLOW,"G2B one resilient day check","success")
        elif rid==current_id:
            if (wf!=FIRST_WORKFLOW or row["head_branch"]!="main" or row["head_sha"]!=head or row["event"]!="push"
                    or row["run_attempt"]!=1 or row["status"]!="in_progress"):
                bad("reviewed current first-pilot identity not found")
        elif (row.get("status")!="completed" or any(timed(row[k]).date()>=today for k in
                                                          ("created_at","updated_at","run_started_at"))):
            if not github.skipped_legacy_source(row):
                bad("there is another pending or current-day credential-capable Actions run")
    if current_id not in seen or (today==validated and not {ORIGINAL_ID,PROBE_ID,r["run_id"]}<=seen):
        bad("Actions history did not include required exact source and pilot evidence")
    # Later KST days are admitted only when the same complete history shows no overlapping source use.
    spent={k:(r["attempts"][k]+PREVIOUS[k] if today==validated else 0) for k in SERVICES}
    print(json.dumps({"source_quota_evidence":"verified_prior_admission_counts",
                      "prior_same_day_attempts":spent,"per_service_day_cap":POLICY_CAP},sort_keys=True),flush=True)
    return spent

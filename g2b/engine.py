"""Limited, auditable collection; one SQLite transaction per complete source page."""
import json
import re
import sqlite3
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from time import monotonic_ns
from .db import digest, observe, utc, measures, encode
from .streams import STREAMS, BUSINESS, dates, process_stream
from .wire import SourceError, val

KST = ZoneInfo("Asia/Seoul")
SERVICES = ("awards","contracts","standard","bids","process")
RETRYABLE_TRANSPORT = frozenset({"connection_reset","network_timeout"})

class FairTimePause(SourceError):
    pass

def limits(text):
    if not text:
        return dict.fromkeys(SERVICES,20)
    try:
        v=json.loads(text)
    except (ValueError,TypeError):
        raise ValueError("invalid_daily_limits") from None
    if not isinstance(v,dict) or set(v)!=set(SERVICES) or any(type(n)!=int or not 0<=n<=1000000 for n in v.values()):
        raise ValueError("invalid_daily_limits")
    return v

class Session:
    def __init__(self,c,wire,mode,per_job,per_run,daily,fail_fast=False,transport_retries=0,fair_source=False,fair_max_seconds=None):
        if not 1<=per_job<=20 or not 1<=per_run<=10000:
            raise ValueError("invalid_call_budget")
        if type(transport_retries) is not int or not 0<=transport_retries<=8 or (
                transport_retries and (mode!="day" or not fail_fast)):
            raise ValueError("invalid_transport_retry_policy")
        if fair_source and (mode!="day" or not fail_fast):
            raise ValueError("invalid_fair_source_policy")
        if fair_max_seconds is not None and (not fair_source or not 1<=fair_max_seconds<=1100):
            raise ValueError("invalid_fair_time_budget")
        self.fair_deadline_ns=None if fair_max_seconds is None else monotonic_ns()+fair_max_seconds*1_000_000_000
        self.c,self.wire,self.jobcap,self.cap,self.daily=c,wire,per_job,per_run,daily
        self.calls=0
        self.fail_fast=bool(fail_fast)
        self.retry_cap=transport_retries
        self.transport_retries=0
        self.transport_retry_reasons={}
        self.fair_source=bool(fair_source)
        self.service_circuits={}
        self.service_attempts=dict.fromkeys(SERVICES,0)
        with c:
            self.id=c.execute("INSERT INTO collection_runs(mode,started_utc,status) VALUES (?,?,'running')",
                (mode,utc())).lastrowid

    def pause_service(self,s,reason):
        if not self.fair_source or reason not in RETRYABLE_TRANSPORT:
            return False
        # Circuit lifetime is this run, not a license for automatic replay.
        self.service_circuits.setdefault(s.service,reason)
        return True

    def request(self,s,day,page=1,size=100,identifier=None,cycle=""):
        if s.service in self.service_circuits:
            raise SourceError("transport_circuit_open")
        try:
            return self._request_once(s,day,page,size,identifier,cycle)
        except SourceError as err:
            if (self.transport_retries>=self.retry_cap or err.code not in RETRYABLE_TRANSPORT
                    or self.calls>=self.cap):
                raise
            # A one-request recovery subtask for this exact page, not a
            # restarted ordinary page range. No cursor or request changed.
            return self._request_once(s,day,page,size,identifier,cycle,retry_reason=err.code)

    def _request_once(self,s,day,page,size,identifier,cycle,*,retry_reason=None):
        if self.fair_deadline_ns is not None and monotonic_ns()>=self.fair_deadline_ns:
            raise FairTimePause("run_time_limit")
        if self.calls>=self.cap:
            raise SourceError("run_budget_exhausted")
        now=datetime.now(KST).date().isoformat()
        with self.c:
            self.c.execute("INSERT OR IGNORE INTO quota_usage VALUES (?,?,0)",(now,s.service))
            if self.c.execute("UPDATE quota_usage SET attempts=attempts+1 WHERE kst_day=? AND service=? AND attempts<?",
                     (now,s.service,self.daily[s.service])).rowcount!=1:
                raise SourceError("daily_budget_exhausted")
            if retry_reason is None:
                first=((page-1)//self.jobcap)*self.jobcap+1; last=first+self.jobcap-1
                token=digest([cycle,s.id,day,identifier,first,last])
                shard_cap=self.jobcap
            else:
                first=last=page
                token=digest(["one_transport_recovery",cycle,s.id,day,identifier,size,page])
                shard_cap=1
            self.c.execute("INSERT OR IGNORE INTO call_shards VALUES (?,?,?,?,?,0)",(self.id,token,s.service,first,last))
            if self.c.execute("UPDATE call_shards SET attempts=attempts+1 WHERE run=? AND token=? AND attempts<?",
                    (self.id,token,shard_cap)).rowcount!=1:
                raise SourceError("job_budget_exhausted")
            self.c.execute("UPDATE collection_runs SET calls=calls+1 WHERE id=?",(self.id,))
        self.calls+=1                         # reserve BEFORE the request, even on HTTP failure
        self.service_attempts[s.service]+=1
        if retry_reason is not None:
            self.transport_retries+=1
            self.transport_retry_reasons[retry_reason]=self.transport_retry_reasons.get(retry_reason,0)+1
        return self.wire.get(s,day,page,size,identifier)

    def finish(self,status,reason=None):
        with self.c:
            self.c.execute("UPDATE collection_runs SET ended_utc=?,status=?,reason=? WHERE id=?",
                           (utc(),status,reason,self.id))

def plan(c,mode,start,end,as_of=None,reconcile=False):
    # A base window always scans a complete calendar date. Intraday windows
    # are deliberately different observations, NOT a certification of an
    # as-yet-unfinished day. A repeated dispatch reuses its saved slot label.
    tasks=[]
    if mode in ("day","backfill"):
        tasks.extend(("baseline",d) for d in dates(start,end))
    else:
        d=date.fromisoformat(end)
        now=datetime.fromisoformat(as_of) if as_of else datetime.now(KST)
        if not now.tzinfo:
            raise ValueError("as_of_requires_utc_offset")
        local=now.astimezone(KST)
        if local.date()!=d:
            raise ValueError("slot_date_mismatch")
        slot=f"slot:{end}T"+("1117" if (local.hour,local.minute)<(17,17) else "1717")
        # If ticks were missed since the last complete baseline, queue each
        # unsealed calendar day. Never silently jump over a failed partition.
        last=c.execute("SELECT max(day) FROM collection_state WHERE cycle='baseline' AND day<?",(end,)).fetchone()[0]
        first=(date.fromisoformat(last) if last else d-timedelta(days=1))
        if first<d:
            tasks.extend(("baseline",x) for x in dates(first.isoformat(),(d-timedelta(days=1)).isoformat()))
        if reconcile:
            tasks.extend((slot+":recheck",x) for x in dates((d-timedelta(days=7)).isoformat(),(d-timedelta(days=1)).isoformat()))
        tasks.append((slot,end))
    with c:
        for cycle,day in tasks:
            c.executemany("INSERT OR IGNORE INTO collection_state(cycle,day,stream) VALUES (?,?,?)",
                          [(cycle,day,s.id) for s in STREAMS.values()])
    return tasks

def require_range(c,start,end):
    for day in dates(start,end):
        complete={k[0] for k in c.execute("SELECT stream FROM collection_state WHERE cycle='baseline' AND day=? AND status='done'",(day,))}
        if complete!=set(STREAMS):
            raise SourceError("range_incomplete")
    if c.execute("SELECT 1 FROM process_queue WHERE day BETWEEN ? AND ? AND status<>'done' LIMIT 1",(start,end)).fetchone():
        raise SourceError("range_incomplete")

def store_page(c,t,rows,total):
    """Rows, source versions, observations and cursor commit or roll back together."""
    page=t["next_page"]; s=STREAMS[t["stream"]]
    if t["expected"] is not None and t["expected"]!=total:
        raise SourceError("source_total_drift")
    if len(rows)!=max(0,min(100,total-(page-1)*100)):
        raise SourceError("page_count_mismatch")
    with c:
        stamp=utc()
        hashes=[observe(c,s,row,stamp) for row in rows]
        unique=set(hashes)
        for h in unique:
            old=c.execute("SELECT page FROM page_members WHERE task=? AND fingerprint=?",(t["id"],h)).fetchone()
            if old is not None:
                raise SourceError("overlapping_source_pages")
            c.execute("INSERT INTO page_members VALUES (?,?,?)",(t["id"],h,page))
        observed=t["observed"]+len(rows)
        if observed>total:
            raise SourceError("page_count_mismatch")
        c.execute("INSERT INTO page_receipts VALUES (?,?,?,?,?,?)",(t["id"],page,len(rows),total,digest(hashes),stamp))
        c.execute("INSERT INTO page_metrics VALUES (?,?,?)",(t["id"],page,encode(measures(s,rows,hashes))))
        c.execute("UPDATE collection_state SET next_page=?,expected=?,observed=?,status=?,reason=NULL WHERE id=?",
               (page+1,total,observed,"done" if observed==total else "pending",t["id"]))
        if observed==total:
            c.execute("DELETE FROM page_members WHERE task=?",(t["id"],))

def invalidate_window(c,t,reason):
    # Retain historical source observations. Discard only cursor receipts of
    # the moving window; do not certify it. Retry on a later dispatch.
    with c:
        for lower in ("page_receipts","page_members"):
            c.execute("DELETE FROM "+lower+" WHERE task=?",(t["id"],))
        c.execute("""UPDATE collection_state SET next_page=1,observed=0,expected=NULL,status='blocked',
                  reason=?,restarts=restarts+1 WHERE id=?""",(reason,t["id"]))

def collect(session,mode,start,end,as_of=None,reconcile=False):
    if session.fair_source:
        if mode!="day" or start!=end:
            raise ValueError("fair_source_requires_exact_day")
        try:
            return collect_fair_day(session,start)
        except FairTimePause:
            return 75,{"outcome":"checkpoint","reason":"run_time_limit"}
    c=session.c
    pairs=plan(c,mode,start,end,as_of,reconcile)
    selected=set(pairs)
    # Includes unfinished earlier cycles when catching up. Run limits and
    # daily admission prevent a second dispatch from expanding quota.
    pending=c.execute("SELECT * FROM collection_state WHERE status<>'done' ORDER BY day,id").fetchall()
    errors={}; blocked=set()
    for t0 in pending:
        if mode!="incremental" and (t0["cycle"],t0["day"]) not in selected:
            continue
        s=STREAMS[t0["stream"]]
        if s.service in blocked:
            continue
        while session.calls<session.cap:
            t=c.execute("SELECT * FROM collection_state WHERE id=?",(t0["id"],)).fetchone()
            if t["status"]=="done":
                break
            # A logical work unit has a stable, non-overlapping source page
            # range of up to jobcap (<=20); no re-reading completed pages.
            stop=((t["next_page"]-1)//session.jobcap+1)*session.jobcap
            try:
                for page in range(t["next_page"],stop+1):
                    if session.calls>=session.cap:
                        break
                    t=c.execute("SELECT * FROM collection_state WHERE id=?",(t0["id"],)).fetchone()
                    if t["status"]=="done":
                        break
                    total,rows=session.request(s,t["day"],page,cycle=t["cycle"])
                    store_page(c,t,rows,total)
            except SourceError as err:
                why=err.code
                if why in ("source_total_drift","overlapping_source_pages","missing_page","page_count_mismatch"):
                    invalidate_window(c,t,why)
                else:
                    with c:
                        c.execute("UPDATE collection_state SET status='blocked',reason=? WHERE id=?",(why,t["id"]))
                errors[s.id]=why
                if session.fail_fast:
                    return 1,{"outcome":"source_blocked","reason":why,"service_errors":errors}
                if why in ("daily_budget_exhausted","http_429","http_401","http_403") or why.startswith("api_error_"):
                    blocked.add(s.service)
                break
        if session.calls>=session.cap:
            break
    unfinished=sum(c.execute("""SELECT count(*) FROM collection_state WHERE cycle=? AND day=? AND status<>'done'""",pair).fetchone()[0] for pair in pairs)
    if mode=="incremental":
        unfinished=c.execute("SELECT count(*) FROM collection_state WHERE status<>'done'").fetchone()[0]
    if any(why!="daily_budget_exhausted" for why in errors.values()):
        return 1,{"outcome":"source_blocked","incomplete_tasks":unfinished,"service_errors":errors}
    if unfinished:
        return 75,{"outcome":"checkpoint","incomplete_tasks":unfinished,"service_errors":errors}
    # Only after the primary queries are sealed. One unresolved notice per
    # business/day is a conditional diagnostic, never a replacement for
    # primary collection or a claim that all process links were mirrored.
    selected_days=sorted({d for _,d in pairs})
    for day in selected_days:
        queue_unlinked_awards(c,day)
    oldest=selected_days[0]
    if mode=="incremental":
        previous=c.execute("SELECT min(day) FROM process_queue WHERE status<>'done' AND day<=?",(end,)).fetchone()[0]
        if previous: oldest=min(oldest,previous)
    prc,extra=run_processes(session,oldest,selected_days[-1])
    if prc==0 and mode in ("day","backfill"):
        require_range(c,start,end)
    return prc,{"outcome":"complete" if prc==0 else ("checkpoint" if prc==75 else "source_blocked"),
                "incomplete_tasks":0,"conditional_process":extra,"reason":extra.get("reason")}


def smoke(session,day):
    # Each response is one page (size 1), not evidence of day completeness.
    s0=list(STREAMS.values())
    plan0=[next(s for s in s0 if s.kind==k and s.business in ("goods","all")) for k in ("bid","award","contract","std_contract")]
    reports={}; candidate_bid=None; candidate_award=None
    def sample(s,identifier=None):
        nonlocal candidate_bid,candidate_award
        total,rows=session.request(s,day,1,1,identifier)
        if s.kind in ("bid","award") and rows:
            r=rows[0]
            n=val(r,"bidNtceNo")
            if n:
                ref=(n,val(r,"bidNtceOrd"))
                if s.kind=="bid":
                    candidate_bid=ref
                elif val(r,"fnlSucsfDate","bidwinnrNm","bidwinnrBizno"):
                    candidate_award=ref
        if s.kind=="process" and any(val(r,"bidNtceNo")!=identifier[0] or
                (identifier[1] and val(r,"bidNtceOrd")!=identifier[1]) for r in rows):
            raise SourceError("process_identity_mismatch")
        with session.c:
            for row in rows:
                observe(session.c,s,row,utc())
            session.c.execute("INSERT OR REPLACE INTO smoke_results VALUES (?,?,?,?,?,?)",
                (session.id,s.service,s.op,total,len(rows),"reachable_nonempty" if rows else "reachable_empty"))
        reports[s.service]={"operation":s.op,"outcome":"reachable_nonempty" if rows else "reachable_empty",
                            "source_total":total,"sampled":len(rows)}
        if s.kind=="process":
            reports[s.service]["scope"]="nonempty_identifier_match" if rows else "transport_only"
    for s in plan0+[process_stream("goods")]:
        started=monotonic_ns(); before=session.calls
        source=candidate_award or candidate_bid
        missing=s.kind=="process" and not source
        failed=False
        try:
            if missing:
                raise SourceError("no_observed_bid_for_process")
            sample(s,source if s.kind=="process" else None)
        except SourceError as e:
            failed=True
            reports[s.service]={"operation":s.op,"outcome":"not_attempted" if missing else "failed","reason":e.code}
            with session.c:
                session.c.execute("INSERT OR REPLACE INTO smoke_results VALUES (?,?,?,NULL,NULL,?)",
                                  (session.id,s.service,s.op,e.code))
        admitted=session.calls-before
        d=getattr(session.wire,"diagnostic",{}) if admitted else {}
        stage=d.get("stage","prerequisite" if missing else "admission" if not admitted else "unavailable")
        if failed and stage=="complete":
            stage="source_shape"
        info={"stage":stage,"admitted_attempts":admitted,"wire_attempts":d.get("wire_attempts",None if admitted else 0),
              "elapsed_ms":(monotonic_ns()-started)//1_000_000,"wire_ms":d.get("wire_ms")}
        reports[s.service].update(info)
        with session.c:
            session.c.execute("INSERT OR REPLACE INTO smoke_diagnostics VALUES (?,?,?,?,?,?,?)",
             (session.id,s.service,stage,admitted,info["wire_attempts"],info["elapsed_ms"],info["wire_ms"]))
        if failed and session.fail_fast: break
    return int(any(x["outcome"] not in ("reachable_empty","reachable_nonempty") for x in reports.values())),{"scope":"connectivity_sample_only","services":reports}

def queue_unlinked_awards(c,day):
    with c:
        for b in BUSINESS:
            if c.execute("SELECT 1 FROM process_queue WHERE day=? AND business=? AND reason='award_without_contract'",(day,b)).fetchone():
                continue
            row=c.execute("""SELECT a.notice_no,a.ordinal FROM awards a
                    WHERE a.business=? AND a.notice_no<>'' AND substr(a.final_date,1,10)=?
                    AND NOT EXISTS(SELECT 1 FROM contracts k WHERE k.notice_no=a.notice_no)
                    ORDER BY a.notice_no,a.ordinal LIMIT 1""",(b,day)).fetchone()
            if row:
                enqueue_process(c,b,row[0],row[1] or "",day,"award_without_contract")

def enqueue_process(c,b,n,ord_,day,reason):
    if b not in BUSINESS or not n:
        raise SourceError("process_requires_bid")
    c.execute("""INSERT OR IGNORE INTO process_queue(business,notice_no,ordinal,day,reason)
                 VALUES (?,?,?,?,?)""",(b,n,ord_ or "",day,reason))
    return c.execute("""SELECT id FROM process_queue WHERE business=? AND notice_no=? AND ordinal=? AND day=? AND reason=?""",
                     (b,n,ord_ or "",day,reason)).fetchone()[0]

def run_processes(session,start,end,only=None,*,call_ceiling=None):
    c=session.c; done=0; blocked=0; empty=0; err=None
    turn=min(session.cap,call_ceiling) if call_ceiling is not None else session.cap
    todo=c.execute("""SELECT * FROM process_queue WHERE status<>'done' AND day BETWEEN ? AND ?
                    AND (? IS NULL OR id=?) ORDER BY day,id""",(start,end,only,only)).fetchall()
    for seed in todo:
        while session.calls<turn:
            t=c.execute("SELECT * FROM process_queue WHERE id=?",(seed["id"],)).fetchone()
            if t["status"]=="done":break
            s=process_stream(t["business"]);page=t["next_page"]
            try:
                total,rows=session.request(s,None,page,100,(t["notice_no"],t["ordinal"]),cycle="process:"+str(t["id"]))
                if t["expected"] is not None and t["expected"]!=total:
                    raise SourceError("source_total_drift")
                if len(rows)!=min(100,max(0,total-(page-1)*100)):
                    raise SourceError("page_count_mismatch")
                if any(val(r,"bidNtceNo")!=t["notice_no"] or
                       (t["ordinal"] and val(r,"bidNtceOrd")!=t["ordinal"]) for r in rows):
                    raise SourceError("process_identity_mismatch")
                with c:
                    seen={observe(c,s,r,utc()) for r in rows}
                    for fp in seen:
                        if c.execute("SELECT 1 FROM process_members WHERE job=? AND fp=?",(t["id"],fp)).fetchone():
                            raise SourceError("overlapping_source_pages")
                        c.execute("INSERT INTO process_members VALUES (?,?)",(t["id"],fp))
                    count=t["observed"]+len(rows);status="done" if count==total else "pending"
                    c.execute("UPDATE process_queue SET status=?,next_page=?,expected=?,observed=?,last_error=NULL WHERE id=?",
                               (status,page+1,total,count,seed["id"]))
                    if status=="done":
                        c.execute("DELETE FROM process_members WHERE job=?",(t["id"],))
                        done+=1;empty+=int(total==0)
            except FairTimePause:
                raise
            except SourceError as e:
                err=e.code; blocked+=1
                with c:
                    if err in ("overlapping_source_pages","source_total_drift","page_count_mismatch","missing_page"):
                        c.execute("DELETE FROM process_members WHERE job=?",(t["id"],))
                        c.execute("UPDATE process_queue SET next_page=1,expected=NULL,observed=0 WHERE id=?",(t["id"],))
                    c.execute("UPDATE process_queue SET status='blocked',last_error=? WHERE id=?",(err,t["id"]))
                if session.pause_service(s,err):
                    err="transport_circuit_open"
                break
        if err or session.calls>=turn: break
    left=c.execute("""SELECT count(*) FROM process_queue WHERE status<>'done' AND day BETWEEN ? AND ?
                    AND (? IS NULL OR id=?)""",(start,end,only,only)).fetchone()[0]
    fatal=bool(err and err!="transport_circuit_open" and (session.fair_source or err!="daily_budget_exhausted"))
    return (1 if fatal else 75 if left else 0),{
        "finished":done,"returned_empty":empty,"pending":left,"blocked":blocked,"reason":err}


def fair_snapshot(c,day):
    remaining=dict.fromkeys(SERVICES,0)
    for key,n in c.execute("""SELECT stream,count(*) FROM collection_state
            WHERE cycle='baseline' AND day=? AND status<>'done' GROUP BY stream""",(day,)):
        remaining[STREAMS[key].service]+=n
    remaining["process"],process_pages=c.execute("""SELECT
          coalesce(sum(status<>'done'),0),coalesce(sum(next_page-1),0)
          FROM process_queue WHERE day=?""",(day,)).fetchone()
    pages,rows=c.execute("""SELECT count(*),coalesce(sum(r.count),0)
          FROM page_receipts r JOIN collection_state s ON r.task=s.id
          WHERE s.cycle='baseline' AND s.day=?""",(day,)).fetchone()
    return {"remaining_streams":remaining,"received_pages":pages,"received_rows":rows,"process_pages":process_pages}


def collect_fair_day(session,day):
    """One completed date. Each service gets at most one page-shard per round."""
    c=session.c
    plan(c,"day",day,day)
    order=("bids","awards","contracts","standard")
    by_service={s:[] for s in order}
    for i,key in c.execute("""SELECT id,stream FROM collection_state WHERE cycle='baseline'
                             AND day=? AND status<>'done' ORDER BY day,id""",(day,)):
        by_service[STREAMS[key].service].append(i)
    positions=dict.fromkeys(order,0)
    errors={}
    last_process=None
    observed_award_calls=-1
    while session.calls<session.cap:
        before=session.calls
        for svc in order:
            if svc in session.service_circuits or session.calls>=session.cap:
                continue
            ids=by_service[svc]
            while positions[svc]<len(ids):
                tid=ids[positions[svc]]
                t=c.execute("SELECT * FROM collection_state WHERE id=?",(tid,)).fetchone()
                if t["status"]!="done":
                    break
                positions[svc]+=1
            if positions[svc]==len(ids):
                continue
            s=STREAMS[t["stream"]]
            stop=((t["next_page"]-1)//session.jobcap+1)*session.jobcap
            while t["next_page"]<=stop and t["status"]!="done" and session.calls<session.cap:
                try:
                    total,rows=session.request(s,day,t["next_page"],cycle=t["cycle"])
                    store_page(c,t,rows,total)
                except FairTimePause:
                    raise
                except SourceError as err:
                    why=err.code
                    errors[s.id]=why
                    if why in ("source_total_drift","overlapping_source_pages","missing_page","page_count_mismatch"):
                        invalidate_window(c,t,why)
                    else:
                        with c:
                            c.execute("UPDATE collection_state SET status='blocked',reason=? WHERE id=?",(why,t["id"]))
                    if session.pause_service(s,why):
                        break
                    return 1,{"outcome":"source_blocked","reason":why,"service_errors":errors}
                t=c.execute("SELECT * FROM collection_state WHERE id=?",(tid,)).fetchone()
        if "process" not in session.service_circuits and session.calls<session.cap:
            if observed_award_calls!=session.service_attempts["awards"]:
                observed_award_calls=session.service_attempts["awards"]
                # Genuine source identity required. A discovery on a partial
                # day is not evidence that a missing contract never existed.
                queue_unlinked_awards(c,day)
            rc,last_process=run_processes(session,day,day,call_ceiling=session.calls+session.jobcap)
            if rc==1:
                return 1,{"outcome":"source_blocked","reason":last_process["reason"],
                           "conditional_process":last_process,"service_errors":errors}
        if session.calls==before:
            break
    remaining=fair_snapshot(c,day)["remaining_streams"]
    left=sum(remaining.values())
    if left:
        reason="transport_circuit_open" if session.service_circuits else "run_budget_exhausted"
        return 75,{"outcome":"checkpoint","reason":reason,"incomplete_tasks":left,
                   "service_errors":errors,"conditional_process":last_process}
    require_range(c,day,day)
    return 0,{"outcome":"complete","incomplete_tasks":0,"conditional_process":last_process}

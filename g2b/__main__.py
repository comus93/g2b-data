"""Aggregate-only CLI. Exit 75 = guarded incomplete, never 'successful collection'."""
import argparse
from datetime import date, datetime
import json
import os
from pathlib import Path
import sqlite3
import sys
from urllib.parse import unquote
from .db import connect, stats, verify, utc, observe
from .engine import KST, Session, collect, limits, require_range, smoke, enqueue_process, run_processes, fair_snapshot
from .streams import BUSINESS, dates, process_stream
from .wire import SourceError, Wire

def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument("mode",choices=["smoke","day","backfill","incremental","process","verify","stats"])
    p.add_argument("--db",required=True)
    p.add_argument("--date"); p.add_argument("--start"); p.add_argument("--end")
    p.add_argument("--reconcile",action="store_true")
    p.add_argument("--fail-fast",action="store_true",help="stop this smoke/day diagnostic after first source error")
    p.add_argument("--transport-retries",type=int,default=0,help="day --fail-fast only; 0..8 extra same-page typed transport attempts")
    p.add_argument("--fair-source",action="store_true",help="day --fail-fast only; pause one service on a typed transport fault")
    p.add_argument("--fair-max-seconds",type=int,help="cooperative cutoff for admitting the next fair-mode page")
    p.add_argument("--as-of",help="immutable ISO-8601 slot time with timezone, Asia/Seoul operating day")
    p.add_argument("--budget",type=int,default=20,help="per distinct page-range job; 1..20")
    p.add_argument("--run-budget",type=int,help="whole dispatch allowance, separately constrained by KST service limits")
    p.add_argument("--business",choices=list(BUSINESS))
    a=p.parse_args(argv); session=None; c=None; before=None; ret=1; report={}; start=utc()
    try:
        if a.fair_source and (a.mode!="day" or not a.fail_fast or a.start or a.end):
            raise ValueError("invalid_fair_source_policy")
        if a.fair_max_seconds is not None and (not a.fair_source or not 1<=a.fair_max_seconds<=1100):
            raise ValueError("invalid_fair_time_budget")
        if not 0<=a.transport_retries<=8 or (a.transport_retries and (a.mode!="day" or not a.fail_fast)):
            raise ValueError("invalid_transport_retry_policy")
        if a.fail_fast and a.mode not in ("day","smoke"): raise ValueError("invalid_fail_fast_mode")
        if a.mode in ("day","smoke","incremental") and not a.date:
            raise ValueError("date_required")
        if a.mode=="backfill" and not(a.start and a.end):
            raise ValueError("range_required")
        if bool(a.start)!=bool(a.end): raise ValueError("incomplete_range")
        if a.date and date.fromisoformat(a.date)>datetime.now(KST).date():
            raise ValueError("future_day_not_allowed")
        if a.start: tuple(dates(a.start,a.end))
        if a.mode in ("day","backfill") and (a.end or a.date)>=datetime.now(KST).date().isoformat():
            raise ValueError("use_incremental_for_open_calendar_day")
        if a.mode in ("stats","verify") and not Path(a.db).is_file():
            raise ValueError("database_missing")
        c=connect(a.db)
        if a.mode in ("verify","stats"):
            verify(c)
            if a.start: require_range(c,a.start,a.end)
            report=stats(c,a.date) if a.mode=="stats" else {"outcome":"integrity_ok","closed_range_verified":bool(a.start)}
            ret=0
        else:
            key=os.environ.get("DATA_GO_KR_API_KEY","").strip()
            cap=a.run_budget if a.run_budget is not None else a.budget
            if cap>20 and not os.getenv("G2B_DAILY_LIMITS_JSON"):
                raise ValueError("explicit_daily_limits_required")
            if a.fair_source:
                before=fair_snapshot(c,a.date)
            session=Session(c,Wire(unquote(key)),a.mode,a.budget,cap,limits(os.getenv("G2B_DAILY_LIMITS_JSON")),
                            fail_fast=a.fail_fast,transport_retries=a.transport_retries,fair_source=a.fair_source,fair_max_seconds=a.fair_max_seconds)
            if a.mode=="smoke":
                ret,report=smoke(session,a.date)
            elif a.mode=="process":
                ident=(os.getenv("G2B_NOTICE_NO","").strip(),os.getenv("G2B_NOTICE_ORD","").strip())
                if not a.business or not ident[0]: raise ValueError("process_identifier_required")
                dd=a.date or datetime.now(KST).date().isoformat()
                with c: job=enqueue_process(c,a.business,ident[0],ident[1],dd,"explicit")
                ret,details=run_processes(session,dd,dd,job)
                report={"outcome":"conditional_lookup_complete" if ret==0 else "conditional_lookup_pending",
                        "conditional_process":details}
            else:
                ret,report=collect(session,a.mode,a.start or a.date,a.end or a.date,a.as_of,a.reconcile)
            verify(c)
    except SourceError as e:
        ret,report=(75 if e.code in ("daily_budget_exhausted","run_budget_exhausted","range_incomplete") else 1),{"outcome":e.code}
    except (ValueError,ImportError):
        ret,report=2,{"outcome":"invalid_config_or_upstream_missing"}
    except (OSError,sqlite3.Error):
        ret,report=1,{"outcome":"io_or_database_error"}
    except Exception:
        # Do NOT expose tracebacks: HTTP exceptions can contain credential-bearing URLs.
        ret,report=1,{"outcome":"unclassified_error"}
    finally:
        if session:
            session.finish({0:"complete",75:"checkpoint"}.get(ret,"failed"),report.get("outcome"))
            report["attempted_calls"]=session.calls
            if a.transport_retries or a.fair_source:
                report["transport_retries"]=session.transport_retries
                report["transport_retry_reasons"]=session.transport_retry_reasons
            if a.fair_source:
                report.update(fair_snapshot(c,a.date))
                report["received_pages_before"]=before["received_pages"]
                report["process_pages_before"]=before["process_pages"]
                report["service_attempts"]=session.service_attempts
                report["service_circuits"]=session.service_circuits
        if c: c.close()
    print(json.dumps({"mode":a.mode,"started_utc":start,"ended_utc":utc(),**report},ensure_ascii=False,sort_keys=True))
    return ret

if __name__=="__main__":
    sys.exit(main())

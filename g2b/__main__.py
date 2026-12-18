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
from .engine import KST, Session, collect, limits, require_range, smoke
from .streams import BUSINESS, dates, process_stream
from .wire import SourceError, Wire

def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument("mode",choices=["smoke","day","backfill","incremental","process","verify","stats"])
    p.add_argument("--db",required=True)
    p.add_argument("--date"); p.add_argument("--start"); p.add_argument("--end")
    p.add_argument("--reconcile",action="store_true")
    p.add_argument("--as-of",help="immutable ISO-8601 slot time with timezone, Asia/Seoul operating day")
    p.add_argument("--budget",type=int,default=20,help="per distinct page-range job; 1..20")
    p.add_argument("--run-budget",type=int,help="whole dispatch allowance, separately constrained by KST service limits")
    p.add_argument("--business",choices=list(BUSINESS))
    a=p.parse_args(argv); session=None; c=None; ret=1; report={}; start=utc()
    try:
        if a.mode in ("day","smoke","incremental") and not a.date:
            raise ValueError("date_required")
        if a.mode=="backfill" and not(a.start and a.end):
            raise ValueError("range_required")
        if bool(a.start)!=bool(a.end): raise ValueError("incomplete_range")
        if a.date: date.fromisoformat(a.date)
        if a.start: tuple(dates(a.start,a.end))
        if a.mode in ("day","backfill") and (a.end or a.date)>=datetime.now(KST).date().isoformat():
            raise ValueError("use_incremental_for_open_calendar_day")
        if a.mode in ("stats","verify") and not Path(a.db).is_file():
            raise ValueError("database_missing")
        c=connect(a.db)
        if a.mode in ("verify","stats"):
            verify(c)
            if a.start: require_range(c,a.start,a.end)
            report=stats(c) if a.mode=="stats" else {"outcome":"integrity_ok","closed_range_verified":bool(a.start)}
            ret=0
        else:
            key=os.environ.get("DATA_GO_KR_API_KEY","").strip()
            cap=a.run_budget if a.run_budget is not None else a.budget
            if cap>20 and not os.getenv("G2B_DAILY_LIMITS_JSON"):
                raise ValueError("explicit_daily_limits_required")
            session=Session(c,Wire(unquote(key)),a.mode,a.budget,cap,limits(os.getenv("G2B_DAILY_LIMITS_JSON")))
            if a.mode=="smoke":
                ret,report=smoke(session,a.date)
            elif a.mode=="process":
                ident=(os.getenv("G2B_NOTICE_NO","").strip(),os.getenv("G2B_NOTICE_ORD","").strip())
                if not a.business or not ident[0]: raise ValueError("process_identifier_required")
                s=process_stream(a.business)
                # Conditional lookup; aggregate-only output and private raw preservation.
                total,rows=session.request(s,None,1,100,ident); all_rows=list(rows)
                pages=(total+99)//100
                if pages>min(a.budget,cap): raise SourceError("conditional_lookup_too_large")
                for page in range(2,pages+1):
                    new_total,more=session.request(s,None,page,100,ident)
                    if new_total!=total: raise SourceError("source_total_drift")
                    all_rows+=more
                if any(str(r.get("bidNtceNo",""))!=ident[0] for r in all_rows): raise SourceError("process_id_mismatch")
                with c:
                    for r in all_rows: observe(c,s,r,utc())
                ret,report=0,{"outcome":"conditional_lookup_complete","total":total}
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
        if c: c.close()
    print(json.dumps({"mode":a.mode,"started_utc":start,"ended_utc":utc(),**report},ensure_ascii=False,sort_keys=True))
    return ret

if __name__=="__main__":
    sys.exit(main())

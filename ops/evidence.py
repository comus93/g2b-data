"""Fixed metrics, never arbitrary SQL column contents, error bodies or individual records."""
import json
import sqlite3
from pathlib import Path
from g2b.streams import BUSINESS, STREAMS, process_stream

SERVICES={"bids","awards","contracts","standard","process"}
OPS={s.op for s in STREAMS.values()}|{process_stream(b).op for b in BUSINESS}
def print_probe(path,day):
    report={}
    if Path(path).exists():
        with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as c:
            if c.execute("SELECT count(*) FROM sqlite_master WHERE name='smoke_results' AND type='table'").fetchone()[0]:
                for service,op,n,sampled,outcome in c.execute("SELECT service,op,total,page_rows,outcome FROM smoke_results"):
                    if service in SERVICES and op in OPS:
                        report[service]={"op":op,"outcome":outcome if outcome in ("reachable_nonempty","reachable_empty") else "failed",
                                         "source_rows":n if type(n)==int else None,"sampled":sampled if type(sampled)==int else None}
    for service in SERVICES: report.setdefault(service,{"outcome":"not_verified"})
    print("probe date="+day+" "+json.dumps(report,sort_keys=True))
    return all(s["outcome"] in ("reachable_nonempty","reachable_empty") for s in report.values())

def print_day(path,day):
    report=[]
    with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as c:
        tables={x[0] for x in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "collection_state" not in tables: return False
        tasks={x[0]:x[1:] for x in c.execute(
            """SELECT s.stream,s.status,s.expected,s.observed,count(p.page)
               FROM collection_state s LEFT JOIN page_receipts p ON p.task=s.id
               WHERE s.cycle='baseline' AND s.day=? GROUP BY s.id""",(day,))}
        for ident,s in STREAMS.items():
            status,total,read,pages=tasks.get(ident,("missing",None,0,0))
            report.append({"service":s.service,"business":s.business,"kind":s.kind,"operation":s.op,
                           "status":status if status in ("done","pending","blocked") else "not_verified",
                           "source_total":total,"observed":read,"pages":pages})
        # The day-check snapshot contains only this day. Always numerator + denominator.
        identity={}
        for label,table,col in (("winning_supplier_id","awards","biz_no"),("party_supplier_id","contract_parties","biz_no"),
                                ("award_amount","awards","amount"),("contract_value","contracts","amount"),
                                ("contract_buyer","contracts","buyer"),("notice_number","bids","notice_no"),
                                ("change_or_delete_time","contract_history","source_event_time")):
            if table in tables:
                n=c.execute("SELECT count(*),count(nullif(trim("+col+"),'')) FROM "+table).fetchone()
                identity[label]={"total":n[0],"present":n[1]}
        matched={}
        for kind in ("std_bid","std_contract","std_award"):
            matched[kind]=dict(zip(("reference_rows","related_primary_key","without_match","incomparable"),c.execute(
              "SELECT count(*),coalesce(sum(has_primary_key_match=1),0),coalesce(sum(has_primary_key_match=0),0),count(*)-count(has_primary_key_match) FROM reconciliation WHERE stream_kind=?",(kind,)).fetchone()))
        calls={k:v for k,v in c.execute("SELECT service,sum(attempts) FROM quota_usage GROUP BY service") if k in SERVICES and type(v)==int}
    print("day date="+day+" "+json.dumps({"streams":report,"fields":identity,"reconciliation":matched,"actual_attempts":calls},
                                           sort_keys=True,separators=(",",":")))
    return all(r["status"]=="done" and r["source_total"]==r["observed"] for r in report)

"""Fixed metrics, never arbitrary SQL column contents, error bodies or individual records."""
import json
import re
import sqlite3
from pathlib import Path
from g2b.streams import BUSINESS, STREAMS, process_stream

SERVICES={"bids","awards","contracts","standard","process"}
OPS={s.op for s in STREAMS.values()}|{process_stream(b).op for b in BUSINESS}
def safe_reason(value):
    if not isinstance(value,str): return None
    # Exact names from the pinned upstream client branches and our local validator;
    # only protocol status numerals are admitted, never upstream messages.
    exact={"transport_error","response_too_large","invalid_json_response","api_error_unknown",
           "missing_or_invalid_total_count","invalid_items_shape","inconsistent_total_count",
           "page_item_count_exceeds_reported_total","page_size_mismatch","page_number_mismatch",
           "process_identity_mismatch","process_requires_bid","unsupported_composite_shape",
           "unsupported_composite_layout","unknown_corp_layout","unknown_agency_layout",
           "missing_corp_identity","missing_agency_identity","unknown_service","missing_api_key",
           "dns_resolution_failed","tls_validation_failed","tls_handshake_error","network_timeout",
           "connection_refused","connection_reset","network_unreachable","tls_protocol_error",
           "upstream_error_unspecified","upstream_query_rejected","no_observed_bid_for_process","malformed_api_response","service_not_allowed",
           "source_total_drift","overlapping_source_pages","missing_page","page_count_mismatch","daily_budget_exhausted",
           "run_budget_exhausted","unclassified_error","invalid_config_or_upstream_missing","malformed_response",
           "missing_primary_contract_number","missing_primary_notice_number","invalid_json","unsupported_content_type",
           "invalid_page","process_id_mismatch","conditional_lookup_too_large","missing_upstream","network_error"}
    return value if value in exact or re.fullmatch(r"(api_error_[0-9]{1,3}|http_[1-5][0-9]{2})",value) else "unspecified"
def call_counts(db):
    counts=dict.fromkeys(sorted(SERVICES),0)
    if not db.execute("SELECT count(*) FROM sqlite_master WHERE name='quota_usage' AND type='table'").fetchone()[0]:
        return None
    for service,n in db.execute("SELECT service,sum(attempts) FROM quota_usage GROUP BY service"):
        if service in counts and type(n)==int and n>=0: counts[service]=n
    return counts

def print_probe(path,day):
    report={}; calls=None; timings={}
    if Path(path).exists():
        with sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True) as c:
            calls=call_counts(c)
            tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "smoke_diagnostics" in tables:
                enum={"prerequisite","admission","request_parameters","native_https","response_decode",
                      "response_validate","projection","source_shape","complete","unavailable"}
                for svc,stage,admitted,wire,elapsed,wire_ms in c.execute(
                        """SELECT service,stage,admitted_attempts,wire_attempts,elapsed_ms,wire_ms
                           FROM smoke_diagnostics ORDER BY run"""):
                    if svc not in SERVICES: continue
                    timings[svc]={"stage":stage if stage in enum else "unspecified",
                                  **{k:n if type(n)==int and n>=0 else None for k,n in
                                     (("admitted_attempts",admitted),("wire_attempts",wire),
                                      ("elapsed_ms",elapsed),("wire_ms",wire_ms))}}
            if "smoke_results" in tables:
                for service,op,n,sampled,outcome in c.execute("SELECT service,op,total,page_rows,outcome FROM smoke_results"):
                    if service in SERVICES and op in OPS:
                        report[service]={"op":op,"outcome":outcome if outcome in ("reachable_nonempty","reachable_empty") else "failed",
                                         "source_rows":n if type(n)==int else None,"sampled":sampled if type(sampled)==int else None,
                                         "cause":None if outcome in ("reachable_nonempty","reachable_empty") else safe_reason(outcome)}
    for service in SERVICES: report.setdefault(service,{"outcome":"not_verified"})
    for service, record in report.items():
        n=calls.get(service) if calls is not None else None
        record["attempts"]=n  # durable quota reservations, not proved HTTP transmissions
        record.update(timings.get(service,{}))
        if n==0:
            record["outcome"]="skipped"
        if service=="process" and record["outcome"] in ("reachable_nonempty","reachable_empty"):
            record["scope"]="nonempty_identifier_match" if record["outcome"]=="reachable_nonempty" else "transport_only"
    measured=[t["wire_attempts"] for t in timings.values()]
    total_wire=sum(measured) if len(measured)==len(SERVICES) and all(n is not None for n in measured) else None
    print("probe date="+day+" "+json.dumps({"services":report,"total_attempts":sum(calls.values()) if calls is not None else None,
                                           "total_wire_attempts":total_wire},sort_keys=True))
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
        from g2b.db import stats
        c.row_factory=sqlite3.Row
        scan=stats(c,day).get("scans",[])
        metric_names={"distinct_rows","duplicate_rows","rows_with_title","rows_with_registration_time",
            "rows_with_item","rows_with_open_time","rows_with_award_time","rows_with_sign_date","rows_with_amount",
            "rows_with_notice","rows_with_contract","rows_with_ordinal","rows_with_supplier_name",
            "rows_with_supplier_number","rows_with_demand_agency","rows_with_multiple_parties"}
        bystream={r["stream"]:r for r in scan if r["cycle"]=="baseline" and r["stream"] in STREAMS}
        for rec in report:
            r=bystream.get(rec["operation"]+":"+rec["business"],{})
            rec["measured_pages"]=r.get("measured_pages",0)
            rec["cause"]=safe_reason(r.get("reason"))
            rec["fields"]={k:n for k,n in r.get("metrics",{}).items() if k in metric_names and type(n)==int}
        # The ephemeral day-check snapshot contains only this day. Always numerator + denominator.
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
        calls=call_counts(c)
    print("day date="+day+" "+json.dumps({"streams":report,"fields":identity,"reconciliation":matched,"actual_attempts":calls,"total_attempts":sum(calls.values()) if calls is not None else None},
                                           sort_keys=True,separators=(",",":")))
    return all(r["status"]=="done" and r["source_total"]==r["observed"] and r["measured_pages"]==r["pages"] for r in report)

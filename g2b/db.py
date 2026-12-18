"""Versioned source observations. Protected identities live in the private DB only."""
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from .wire import SourceError, val, bizno

def utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")

def encode(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

def digest(obj):
    return hashlib.sha256(encode(obj).encode()).hexdigest()

SCHEMA = """
CREATE TABLE IF NOT EXISTS source_records(
 id INTEGER PRIMARY KEY, stream TEXT NOT NULL, entity_key TEXT NOT NULL,
 version_hash TEXT NOT NULL, source_registered TEXT, source_changed TEXT,
 first_seen_utc TEXT NOT NULL, last_seen_utc TEXT NOT NULL, raw_json TEXT NOT NULL,
 UNIQUE(stream,version_hash));
CREATE INDEX IF NOT EXISTS source_entity ON source_records(stream,entity_key);
CREATE TABLE IF NOT EXISTS bids(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL,
 notice_no TEXT NOT NULL, ordinal TEXT, title TEXT, item_name TEXT, buyer TEXT,
 demand_agency TEXT, published TEXT, opens_at TEXT);
CREATE INDEX IF NOT EXISTS bids_key ON bids(notice_no,ordinal);
CREATE TABLE IF NOT EXISTS awards(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL,
 notice_no TEXT NOT NULL, ordinal TEXT, lot TEXT, rebid TEXT, title TEXT,
 supplier TEXT, biz_no TEXT, amount TEXT, final_date TEXT, actual_open TEXT, demand_agency TEXT);
CREATE INDEX IF NOT EXISTS awards_key ON awards(notice_no,ordinal);
CREATE TABLE IF NOT EXISTS contracts(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL,
 unified_no TEXT NOT NULL, confirmed_no TEXT, ordinal TEXT, notice_no TEXT, title TEXT,
 buyer TEXT, demand_agencies_json TEXT, item_name TEXT, amount TEXT, total_amount TEXT,
 amount_currency TEXT, total_currency TEXT, signing_date TEXT, period TEXT);
CREATE INDEX IF NOT EXISTS contracts_key ON contracts(unified_no);
CREATE TABLE IF NOT EXISTS contract_parties(
 src INTEGER NOT NULL REFERENCES source_records, seq INTEGER NOT NULL, business TEXT NOT NULL,
 unified_no TEXT NOT NULL, name TEXT, biz_no TEXT, role TEXT, PRIMARY KEY(src,seq));
CREATE TABLE IF NOT EXISTS contract_history(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL,
 unified_no TEXT NOT NULL, confirmed_no TEXT, event_kind TEXT NOT NULL,
 source_event_time TEXT, observed_at TEXT NOT NULL, source_label TEXT);
CREATE INDEX IF NOT EXISTS history_key ON contract_history(unified_no);
CREATE TABLE IF NOT EXISTS procurement_process(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL, notice_no TEXT,
 ordinal TEXT, plan_no TEXT, spec_no TEXT, request_no TEXT, title TEXT);
CREATE TABLE IF NOT EXISTS standards(
 src INTEGER PRIMARY KEY REFERENCES source_records, stream_kind TEXT NOT NULL, business TEXT,
 notice_no TEXT, ordinal TEXT, unified_no TEXT, title TEXT, supplier TEXT, biz_no TEXT,
 amount TEXT, event_date TEXT, actor_role TEXT, bidder_won TEXT, opening_rank TEXT);
CREATE INDEX IF NOT EXISTS standards_key ON standards(unified_no,notice_no,ordinal);
CREATE TABLE IF NOT EXISTS collection_state(
 id INTEGER PRIMARY KEY, cycle TEXT NOT NULL, day TEXT NOT NULL, stream TEXT NOT NULL,
 next_page INTEGER NOT NULL DEFAULT 1, expected INTEGER, observed INTEGER NOT NULL DEFAULT 0,
 status TEXT NOT NULL DEFAULT 'pending', reason TEXT, restarts INTEGER NOT NULL DEFAULT 0,
 UNIQUE(cycle,day,stream));
CREATE INDEX IF NOT EXISTS pending_state ON collection_state(status,day,id);
CREATE TABLE IF NOT EXISTS page_receipts(
 task INTEGER NOT NULL REFERENCES collection_state, page INTEGER NOT NULL, count INTEGER NOT NULL,
 reported_total INTEGER NOT NULL, fingerprint TEXT, observed_utc TEXT NOT NULL,
 PRIMARY KEY(task,page));
CREATE TABLE IF NOT EXISTS page_members(
 task INTEGER NOT NULL REFERENCES collection_state, fingerprint TEXT NOT NULL, page INTEGER NOT NULL,
 PRIMARY KEY(task,fingerprint));
CREATE TABLE IF NOT EXISTS collection_runs(
 id INTEGER PRIMARY KEY, mode TEXT NOT NULL, started_utc TEXT NOT NULL, ended_utc TEXT,
 status TEXT NOT NULL, reason TEXT, calls INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS quota_usage(
 kst_day TEXT NOT NULL, service TEXT NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(kst_day,service));
CREATE TABLE IF NOT EXISTS smoke_results(
 run INTEGER NOT NULL REFERENCES collection_runs, service TEXT NOT NULL, op TEXT NOT NULL,
 total INTEGER, page_rows INTEGER, outcome TEXT NOT NULL, PRIMARY KEY(run,service));
CREATE VIEW IF NOT EXISTS reconciliation AS
 SELECT s.stream_kind,s.business,s.src,s.event_date,
 CASE WHEN s.stream_kind='std_contract' THEN EXISTS(SELECT 1 FROM contracts x WHERE s.unified_no<>'' AND x.unified_no=s.unified_no)
 WHEN s.stream_kind='std_bid' THEN EXISTS(SELECT 1 FROM bids x WHERE s.notice_no<>'' AND x.notice_no=s.notice_no AND x.ordinal=s.ordinal)
 WHEN s.stream_kind='std_award' AND s.actor_role='notice_final_fields_reported' THEN EXISTS(
 SELECT 1 FROM awards x WHERE s.notice_no<>'' AND x.notice_no=s.notice_no AND x.ordinal=s.ordinal)
 ELSE NULL END AS has_primary_key_match
 FROM standards s;
"""
# Tables and views with real records are never dumped to public CI logs.
DATA_TABLES = ("bids","awards","contracts","contract_parties","contract_history",
               "procurement_process","standards","source_records","collection_state","collection_runs")

def connect(path):
    c = sqlite3.connect(path)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    c.execute("PRAGMA busy_timeout=5000")
    if c.execute("PRAGMA user_version").fetchone()[0] not in (0, 1):
        raise SourceError("unknown_schema_version")
    if c.execute("PRAGMA user_version").fetchone()[0] == 0:
        if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone():
            raise SourceError("not_g2b_database")
        c.executescript("BEGIN;\n"+SCHEMA+"\nPRAGMA user_version=1; COMMIT;")
    return c

def ident(stream, row):
    n = val(row, "bidNtceNo", "ntceNo")
    o = val(row, "bidNtceOrd")
    u = val(row, "untyCntrctNo", "cntrctNo", "dcsnCntrctNo")
    if stream.kind in ("contract","change","delete") and not u:
        raise SourceError("missing_primary_contract_number")
    if stream.kind in ("bid","award") and not n:
        raise SourceError("missing_primary_notice_number")
    if stream.kind in ("contract","change","delete","std_contract"):
        return [stream.business,u,val(row,"cntrctOrd"),val(row,"dcsnCntrctNo")]
    if stream.kind == "award":
        return [stream.business,n,o,val(row,"bidClsfcNo"),val(row,"rbidNo"),
                val(row,"bidwinnrBizno","bidwinnrNm")]
    return [stream.business,n,o,val(row,"prcrmntReqNo"),val(row,"bidprcCorpBizrno")]

def observe(c, s, row, stamp):
    k,b = s.kind,s.business
    h = digest(row)
    ek = encode(ident(s,row))
    c.execute("""INSERT INTO source_records
      (stream,entity_key,version_hash,source_registered,source_changed,first_seen_utc,last_seen_utc,raw_json)
      VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(stream,version_hash) DO UPDATE SET last_seen_utc=excluded.last_seen_utc""",
      (s.id,ek,h,val(row,"rgstDt"),val(row,"dltDt","chgDt"),stamp,stamp,encode(row)))
    src=c.execute("SELECT id FROM source_records WHERE stream=? AND version_hash=?",(s.id,h)).fetchone()[0]
    v=lambda *names: val(row,*names)
    def ins(table, values):
        c.execute("INSERT OR IGNORE INTO "+table+" VALUES ("+",".join("?" for _ in values)+")",values)
    n,o,u = v("bidNtceNo","ntceNo"),v("bidNtceOrd"),v("untyCntrctNo","cntrctNo","dcsnCntrctNo")
    if k=="bid":
        ins("bids",(src,b,n,o,v("bidNtceNm"),v("dtilPrdctClsfcNoNm","prdctSpecNm","pubPrcrmntClsfcNm"),
            v("ntceInsttNm"),v("dminsttNm"),v("bidNtceDt"),v("opengDt")))
    elif k=="award":
        ins("awards",(src,b,n,o,v("bidClsfcNo"),v("rbidNo"),v("bidNtceNm"),v("bidwinnrNm"),
            bizno(v("bidwinnrBizno")),v("sucsfbidAmt"),v("fnlSucsfDate"),v("rlOpengDt"),v("dminsttNm")))
    elif k in ("contract","change","delete"):
        if k!="delete":
            ag=row.get("g2bDemandAgencies",[])
            ins("contracts",(src,b,u,v("dcsnCntrctNo"),v("cntrctOrd"),n,v("cntrctNm"),
                v("cntrctInsttNm"),encode(ag),v("pubPrcrmntClsfcNm","prdctNm"),v("thtmCntrctAmt"),
                v("totCntrctAmt"),v("thtmCntrctAmtCrncy"),v("totCntrctAmtCrncy"),
                v("cntrctCnclsDate","cntrctDate"),v("cntrctPrd")))
            for seq,p in enumerate(row.get("g2bBusinessParties",[])):
                ins("contract_parties",(src,seq,b,u,p["name"],p["number"],p["role"]))
        if k!="contract":
            ins("contract_history",(src,b,u,v("dcsnCntrctNo"),k,v("dltDt","chgDt","rgstDt"),stamp,v("chgDivNm")))
    elif k.startswith("std_"):
        # An opening row can name the notice-level winner and an unrelated
        # unsuccessful bidder. NEVER attribute the former's award to the latter.
        name=v("rprsntCorpNm","fnlSucsfCorpNm")
        num=bizno(v("rprsntCorpBizrno","fnlSucsfCorpBizrno"))
        role="standard_reference" if k!="std_award" else (
            "notice_final_fields_reported" if name or num else "opening_only")
        ins("standards",(src,k,v("bsnsDivNm") or b,n,o,u,v("cntrctNm","bidNtceNm"),name,num,
            v("fnlSucsfAmt","cntrctAmt"),v("cntrctCnclsDate","fnlSucsfDate","opengDate","bidNtceDate"),
            role,v("sucsfYn"),v("opengRank")))
        if k=="std_contract" and u and (name or num):
            ins("contract_parties",(src,0,v("bsnsDivNm"),u,name,num,"standard_representative"))
    elif k=="process":
        ins("procurement_process",(src,b,n,o,v("orderPlanNo","orderPlanUntyNo"),v("bfSpecRgstNo"),
            v("prcrmntReqNo"),v("bidNtceNm","orderBizNm")))
    return h

def verify(c):
    if c.execute("PRAGMA integrity_check").fetchall()[0][0] != "ok" or c.execute("PRAGMA foreign_key_check").fetchone():
        raise SourceError("sqlite_integrity_failure")
    bad=c.execute("""SELECT 1 FROM collection_state s WHERE
        (s.status='done' AND (s.expected IS NULL OR s.expected<>s.observed))
        OR s.observed<>(SELECT coalesce(sum(count),0) FROM page_receipts r WHERE r.task=s.id)
        OR s.next_page<>(1+(SELECT count(*) FROM page_receipts r WHERE r.task=s.id))
        LIMIT 1""").fetchone()
    if bad:
        raise SourceError("checkpoint_invariant_failure")

def stats(c):
    return {"table_counts":{t:c.execute("SELECT count(*) FROM "+t).fetchone()[0] for t in DATA_TABLES},
      "coverage":[dict(r) for r in c.execute("SELECT status,count(*) AS tasks,min(day) AS first,max(day) AS last FROM collection_state GROUP BY status")],
      "reconciliation":[dict(r) for r in c.execute("""SELECT stream_kind AS kind,
      count(*) AS observed_rows,sum(has_primary_key_match=1) AS matching,
      sum(has_primary_key_match=0) AS not_matched_to_primary,
      sum(has_primary_key_match IS NULL) AS not_comparable FROM reconciliation GROUP BY stream_kind""")],
      "identity_counts":{"awards_with_supplier_number":c.execute("SELECT count(*) FROM awards WHERE biz_no<>''").fetchone()[0],
      "parties_with_number":c.execute("SELECT count(*) FROM contract_parties WHERE biz_no<>''").fetchone()[0]},
      "api_attempts_by_kst_day":[dict(r) for r in c.execute("SELECT * FROM quota_usage ORDER BY kst_day,service")],
      "sqlite_bytes":c.execute("PRAGMA page_size").fetchone()[0]*c.execute("PRAGMA page_count").fetchone()[0]}

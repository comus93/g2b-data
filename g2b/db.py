"""Versioned source observations. Protected identities live in the private DB only."""
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from .wire import SourceError, val, bizno
from .streams import STREAMS, dates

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
CREATE TABLE IF NOT EXISTS source_fingerprints(
 src INTEGER NOT NULL REFERENCES source_records, original_json_sha256 TEXT NOT NULL,
 first_seen_utc TEXT NOT NULL,last_seen_utc TEXT NOT NULL,upstream_commit TEXT NOT NULL,
 transform TEXT NOT NULL, PRIMARY KEY(src,original_json_sha256,transform));
CREATE TABLE IF NOT EXISTS observed_heads(
 stream TEXT NOT NULL,entity_key TEXT NOT NULL,latest_src INTEGER NOT NULL REFERENCES source_records, PRIMARY KEY(stream,entity_key));
CREATE TABLE IF NOT EXISTS observed_transitions(
 id INTEGER PRIMARY KEY,src INTEGER NOT NULL REFERENCES source_records,prior_src INTEGER REFERENCES source_records,observed_utc TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS transition_src ON observed_transitions(src);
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
CREATE INDEX IF NOT EXISTS award_final_day ON awards(business,substr(final_date,1,10),notice_no,ordinal);
CREATE TABLE IF NOT EXISTS contracts(
 src INTEGER PRIMARY KEY REFERENCES source_records, business TEXT NOT NULL,
 unified_no TEXT NOT NULL, confirmed_no TEXT, ordinal TEXT, notice_no TEXT, title TEXT,
 buyer TEXT, demand_agencies_json TEXT, item_name TEXT, amount TEXT, total_amount TEXT,
 amount_currency TEXT, total_currency TEXT, signing_date TEXT, period TEXT);
CREATE INDEX IF NOT EXISTS contracts_key ON contracts(unified_no);
CREATE INDEX IF NOT EXISTS contract_notice ON contracts(notice_no) WHERE notice_no<>'';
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
CREATE TABLE IF NOT EXISTS process_queue(
 id INTEGER PRIMARY KEY,business TEXT NOT NULL,notice_no TEXT NOT NULL,ordinal TEXT NOT NULL,
 reason TEXT NOT NULL,day TEXT NOT NULL,next_page INTEGER NOT NULL DEFAULT 1, expected INTEGER,
 observed INTEGER NOT NULL DEFAULT 0,status TEXT NOT NULL DEFAULT 'pending',last_error TEXT,
 restart_kst_day TEXT,
 UNIQUE(business,notice_no,ordinal,reason,day));
CREATE TABLE IF NOT EXISTS process_members(
 job INTEGER NOT NULL REFERENCES process_queue, fp TEXT NOT NULL, PRIMARY KEY(job,fp));
CREATE INDEX IF NOT EXISTS process_needs ON process_queue(status,day);
CREATE INDEX IF NOT EXISTS process_candidates ON process_queue(day,business,reason);
CREATE TABLE IF NOT EXISTS baseline_process_plan(
 day TEXT PRIMARY KEY, evaluated_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS standards(
 src INTEGER PRIMARY KEY REFERENCES source_records, stream_kind TEXT NOT NULL, business TEXT,
 notice_no TEXT, ordinal TEXT, unified_no TEXT, title TEXT, supplier TEXT, biz_no TEXT,
 amount TEXT, event_date TEXT, actor_role TEXT, bidder_won TEXT, opening_rank TEXT);
CREATE INDEX IF NOT EXISTS standards_key ON standards(unified_no,notice_no,ordinal);
CREATE TABLE IF NOT EXISTS collection_state(
 id INTEGER PRIMARY KEY, cycle TEXT NOT NULL, day TEXT NOT NULL, stream TEXT NOT NULL,
 next_page INTEGER NOT NULL DEFAULT 1, expected INTEGER, observed INTEGER NOT NULL DEFAULT 0,
 status TEXT NOT NULL DEFAULT 'pending', reason TEXT, restarts INTEGER NOT NULL DEFAULT 0,
 restart_kst_day TEXT,
 UNIQUE(cycle,day,stream));
CREATE INDEX IF NOT EXISTS pending_state ON collection_state(status,day,id);
CREATE INDEX IF NOT EXISTS pending_stream_day ON collection_state(day,id) WHERE status<>'done';
CREATE TABLE IF NOT EXISTS page_receipts(
 task INTEGER NOT NULL REFERENCES collection_state, page INTEGER NOT NULL, count INTEGER NOT NULL,
 reported_total INTEGER NOT NULL, fingerprint TEXT, observed_utc TEXT NOT NULL,
 PRIMARY KEY(task,page));
CREATE TABLE IF NOT EXISTS page_metrics(
 task INTEGER NOT NULL, page INTEGER NOT NULL, measures TEXT NOT NULL, PRIMARY KEY(task,page),
 FOREIGN KEY(task,page) REFERENCES page_receipts(task,page) ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS page_members(
 task INTEGER NOT NULL REFERENCES collection_state, fingerprint TEXT NOT NULL, page INTEGER NOT NULL,
 PRIMARY KEY(task,fingerprint));
CREATE TABLE IF NOT EXISTS collection_runs(
 id INTEGER PRIMARY KEY, mode TEXT NOT NULL, started_utc TEXT NOT NULL, ended_utc TEXT,
 status TEXT NOT NULL, reason TEXT, calls INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS quota_usage(
 kst_day TEXT NOT NULL, service TEXT NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(kst_day,service));
CREATE TABLE IF NOT EXISTS call_shards(
 run INTEGER NOT NULL REFERENCES collection_runs, token TEXT NOT NULL, service TEXT NOT NULL,
 first_page INTEGER NOT NULL,last_page INTEGER NOT NULL,attempts INTEGER NOT NULL,
 PRIMARY KEY(run,token));
CREATE TABLE IF NOT EXISTS smoke_results(
 run INTEGER NOT NULL REFERENCES collection_runs, service TEXT NOT NULL, op TEXT NOT NULL,
 total INTEGER, page_rows INTEGER, outcome TEXT NOT NULL, PRIMARY KEY(run,service));
CREATE TABLE IF NOT EXISTS smoke_diagnostics(
 run INTEGER NOT NULL,service TEXT NOT NULL,stage TEXT NOT NULL,admitted_attempts INTEGER NOT NULL,
 wire_attempts INTEGER,elapsed_ms INTEGER NOT NULL,wire_ms INTEGER,
 PRIMARY KEY(run,service),FOREIGN KEY(run,service) REFERENCES smoke_results(run,service) ON DELETE CASCADE);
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
               "procurement_process","process_queue","standards","source_records","collection_state","collection_runs")

def connect(path,guard=None):
    c = sqlite3.connect(path)
    try:
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("PRAGMA busy_timeout=5000")
        if guard is not None:
            guard.bind(c)
        v=c.execute("PRAGMA user_version").fetchone()[0]
        if v not in (0, 1, 2, 3, 4, 5):
            raise SourceError("unknown_schema_version")
        if v==0 and c.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone():
            raise SourceError("not_g2b_database")
        if v<5:
            # The only altered fields are pending-window metadata; no original
            # procurement record or prior receipt is retroactively fabricated.
            # Add before SCHEMA, because the old tables might already exist.
            changes=[]
            for t in ("process_queue","collection_state"):
                columns={row[1] for row in c.execute("PRAGMA table_info("+t+")")}
                if columns and "restart_kst_day" not in columns:
                    changes.append("ALTER TABLE "+t+" ADD COLUMN restart_kst_day TEXT;\n")
            # Earlier incomplete cursors used projected content hashes for
            # page membership. Start those cursors over, without deleting any
            # observations, rather than compare incompatible membership keys.
            reset="""DELETE FROM page_members WHERE task IN
                  (SELECT id FROM collection_state WHERE status<>'done' AND next_page>1);
              DELETE FROM page_receipts WHERE task IN
                  (SELECT id FROM collection_state WHERE status<>'done' AND next_page>1);
              UPDATE collection_state SET expected=NULL,observed=0,next_page=1,reason='legacy_cursor_requires_recheck'
                  WHERE status<>'done' AND next_page>1;
              DELETE FROM process_members WHERE job IN
                  (SELECT id FROM process_queue WHERE status<>'done' AND next_page>1);
              UPDATE process_queue SET expected=NULL,observed=0,next_page=1,last_error='legacy_cursor_requires_recheck'
                  WHERE status<>'done' AND next_page>1;""" if v else ""
            c.executescript("BEGIN;\n"+"".join(changes)+SCHEMA+"\n"+reset+"\nPRAGMA user_version=5; COMMIT;")
        return c
    except BaseException:
        c.close()
        raise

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
    row=dict(row)
    source_hash=row.pop("g2bOriginalRowSHA256",None)
    if source_hash is not None and (not isinstance(source_hash,str) or len(source_hash)!=64 or
            any(c not in "0123456789abcdef" for c in source_hash)):
        raise SourceError("invalid_source_fingerprint")
    h = digest(row)
    ek = encode(ident(s,row))
    c.execute("""INSERT INTO source_records
      (stream,entity_key,version_hash,source_registered,source_changed,first_seen_utc,last_seen_utc,raw_json)
      VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(stream,version_hash) DO UPDATE SET last_seen_utc=excluded.last_seen_utc""",
      (s.id,ek,h,val(row,"rgstDt"),val(row,"dltDt","chgDt"),stamp,stamp,encode(row)))
    src=c.execute("SELECT id FROM source_records WHERE stream=? AND version_hash=?",(s.id,h)).fetchone()[0]
    if source_hash:
        c.execute("""INSERT INTO source_fingerprints VALUES (?,?,?,?,?,?) ON CONFLICT(src,original_json_sha256,transform)
                   DO UPDATE SET last_seen_utc=excluded.last_seen_utc""",
                  (src,source_hash,stamp,stamp,"f669520323672de7303afdb877614f083434f2ce","g2b-org-v2"))
    head=c.execute("SELECT latest_src FROM observed_heads WHERE stream=? AND entity_key=?",(s.id,ek)).fetchone()
    if head is None or head[0]!=src:
        c.execute("INSERT INTO observed_transitions(src,prior_src,observed_utc) VALUES (?,?,?)",(src,head[0] if head else None,stamp))
        c.execute("""INSERT INTO observed_heads VALUES (?,?,?) ON CONFLICT(stream,entity_key)
                    DO UPDATE SET latest_src=excluded.latest_src""",(s.id,ek,src))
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
    bad=c.execute("""SELECT 1 FROM collection_state s LEFT JOIN (
        SELECT task,count(*) AS pages,sum(count) AS rows,min(page) AS first,max(page) AS last,
               min(reported_total) AS mn,max(reported_total) AS mx,sum(count<>(min(100,max(0,reported_total-(page-1)*100)))) AS invalid
        FROM page_receipts GROUP BY task) r ON r.task=s.id
        WHERE s.status NOT IN ('done','pending','blocked')
           OR (s.status='done' AND (s.expected IS NULL OR s.expected<>s.observed))
           OR (s.status<>'done' AND s.expected IS NOT NULL AND s.observed>=s.expected)
           OR (r.pages IS NULL AND (s.next_page<>1 OR s.expected IS NOT NULL OR s.observed<>0))
           OR (r.pages IS NOT NULL AND (s.expected IS NULL OR r.mn<>s.expected OR r.mx<>s.expected
                 OR r.first<>1 OR r.last<>r.pages OR r.invalid<>0))
           OR s.observed<>coalesce(r.rows,0) OR s.next_page<>1+coalesce(r.pages,0)
        LIMIT 1""").fetchone()
    pbad=c.execute("""SELECT 1 FROM process_queue WHERE status NOT IN ('done','pending','blocked')
          OR (expected IS NULL AND (status='done' OR observed<>0 OR next_page<>1))
          OR (expected IS NOT NULL AND ((status='done' AND (observed<>expected
                  OR next_page<>1+max(1,(expected+99)/100)))
              OR (status<>'done' AND (observed>=expected OR observed<>(next_page-1)*100))))
          UNION ALL SELECT 1 FROM call_shards WHERE attempts>20 OR attempts>last_page-first_page+1 LIMIT 1""").fetchone()
    if bad or pbad:
        raise SourceError("checkpoint_invariant_failure")

def stats(c,day=None):
    out={"table_counts":{t:c.execute("SELECT count(*) FROM "+t).fetchone()[0] for t in DATA_TABLES},
      "coverage":[dict(r) for r in c.execute("SELECT status,count(*) AS tasks,min(day) AS first,max(day) AS last FROM collection_state GROUP BY status")],
      "reconciliation":[dict(r) for r in c.execute("""SELECT stream_kind AS kind,
      count(*) AS observed_rows,sum(has_primary_key_match=1) AS matching,
      sum(has_primary_key_match=0) AS not_matched_to_primary,
      sum(has_primary_key_match IS NULL) AS not_comparable FROM reconciliation GROUP BY stream_kind""")],
      "identity_counts":{"awards_with_supplier_number":c.execute("SELECT count(*) FROM awards WHERE biz_no<>''").fetchone()[0],
      "parties_with_number":c.execute("SELECT count(*) FROM contract_parties WHERE biz_no<>''").fetchone()[0]},
      "api_attempts_by_kst_day":[dict(r) for r in c.execute("SELECT * FROM quota_usage ORDER BY kst_day,service")],
      "sqlite_bytes":c.execute("PRAGMA page_size").fetchone()[0]*c.execute("PRAGMA page_count").fetchone()[0]}

    if day is not None:
        scans=[]
        for st in c.execute("""SELECT id,cycle,stream,status,expected AS source_total,observed AS read_rows,
            next_page-1 AS completed_pages,restarts,reason FROM collection_state
            WHERE day=? ORDER BY cycle,stream""",(day,)):
            record=dict(st); id_=record.pop("id")
            metrics={}
            for r in c.execute("SELECT measures FROM page_metrics WHERE task=?",(id_,)):
                for k,n in json.loads(r[0]).items(): metrics[k]=metrics.get(k,0)+n
            # On migrated or incomplete DBs a missing total is not proof of 0.
            record["metrics"]=metrics
            record["measured_pages"]=c.execute("SELECT count(*) FROM page_metrics WHERE task=?",(id_,)).fetchone()[0]
            scans.append(record)
        out["date"]=day; out["scans"]=scans
    return out

def measures(s,rows,hashes):
    keys=("distinct_rows","duplicate_rows","rows_with_title","rows_with_registration_time","rows_with_item",
          "rows_with_open_time","rows_with_award_time","rows_with_sign_date","rows_with_amount",
          "rows_with_notice","rows_with_contract","rows_with_ordinal","rows_with_supplier_name",
          "rows_with_supplier_number","rows_with_demand_agency","rows_with_multiple_parties")
    m=dict.fromkeys(keys,0)
    m["distinct_rows"]=len(set(hashes));m["duplicate_rows"]=len(rows)-m["distinct_rows"]
    for r in rows:
        def inc(k,*keys):
            if val(r,*keys): m[k]+=1
        inc("rows_with_title","bidNtceNm","cntrctNm")
        inc("rows_with_registration_time","rgstDt")
        inc("rows_with_item","dtilPrdctClsfcNoNm","prdctSpecNm","pubPrcrmntClsfcNm","prdctNm")
        inc("rows_with_open_time","opengDt","rlOpengDt","opengDate")
        inc("rows_with_award_time","fnlSucsfDate")
        inc("rows_with_sign_date","cntrctCnclsDate","cntrctDate")
        inc("rows_with_amount","sucsfbidAmt","fnlSucsfAmt","thtmCntrctAmt","totCntrctAmt","cntrctAmt","asignBdgtAmt")
        inc("rows_with_notice","bidNtceNo","ntceNo")
        inc("rows_with_contract","untyCntrctNo","cntrctNo","dcsnCntrctNo")
        inc("rows_with_ordinal","bidNtceOrd","cntrctOrd")
        ps=r.get("g2bBusinessParties",[])
        m["rows_with_supplier_name"]+=int(bool(val(r,"bidwinnrNm","rprsntCorpNm","fnlSucsfCorpNm") or any(p["name"] for p in ps)))
        m["rows_with_supplier_number"]+=int(bool(bizno(val(r,"bidwinnrBizno","rprsntCorpBizrno","fnlSucsfCorpBizrno")) or any(p["number"] for p in ps)))
        m["rows_with_demand_agency"]+=int(bool(val(r,"dminsttNm","dmndInsttNm") or r.get("g2bDemandAgencies")))
        m["rows_with_multiple_parties"]+=int(len(ps)>1)
    return m


def backfill_summary(c,start,end,detail=False):
    """Fixed-metadata coverage only, never filenames, source rows or identifiers.

    Known pages are computed only for the latest stable receipts. One request
    per unseen/invalidation-reset stream is a lower bound, not a size estimate.
    """
    ds=tuple(dates(start,end))
    tables={row[0] for row in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    def rows(table,sql,args):
        return c.execute(sql,args) if table in tables else ()
    axes=("streams_planned","streams_complete","streams_pending","streams_blocked",
          "streams_missing","known_remaining_pages","remaining_pages_lower_bound",
          "streams_unknown_pages","received_rows","received_pages")
    out=dict.fromkeys(axes,0)
    byday={day:dict.fromkeys(axes,0) for day in ds}
    bystream={s:dict.fromkeys(axes,0) for s in STREAMS}
    states={(day,key):(status,total,observed,page) for day,key,status,total,observed,page in rows(
        "collection_state","""SELECT day,stream,status,expected,observed,next_page FROM collection_state
            WHERE cycle='baseline' AND day BETWEEN ? AND ?""",(start,end)) if key in STREAMS}
    pplan={r[0] for r in rows("baseline_process_plan",
           "SELECT day FROM baseline_process_plan WHERE day BETWEEN ? AND ?",(start,end))}
    still_process=set()
    pcounts=dict.fromkeys(("process_planned","process_complete","process_pending",
          "process_known_remaining_pages","process_unknown_pages","process_rows","process_pages"),0)
    for day,status,total,observed,page in rows("process_queue","""SELECT day,status,expected,observed,next_page
                FROM process_queue WHERE day BETWEEN ? AND ?""",(start,end)):
        pcounts["process_planned"]+=1
        pcounts["process_complete"]+=int(status=="done")
        pcounts["process_pending"]+=int(status!="done")
        pcounts["process_rows"]+=observed
        pcounts["process_pages"]+=page-1
        if status!="done":
            still_process.add(day)
            if total is None: pcounts["process_unknown_pages"]+=1
            else: pcounts["process_known_remaining_pages"]+=max(0,max(1,(total+99)//100)-(page-1))
    for day in ds:
        for key in STREAMS:
            status,total,observed,page=states.get((day,key),("missing",None,0,1))
            known=0 if total is None or status=="done" else max(0,max(1,(total+99)//100)-(page-1))
            unknown=int(status!="done" and total is None)
            block={"streams_planned":1,"streams_complete":int(status=="done"),
                   "streams_pending":int(status!="done"),
                   "streams_blocked":int(status=="blocked"),"streams_missing":int(status=="missing"),
                   "known_remaining_pages":known,"remaining_pages_lower_bound":known+unknown,
                   "streams_unknown_pages":unknown,"received_rows":observed,"received_pages":page-1}
            for k,n in block.items():
                out[k]+=n;byday[day][k]+=n;bystream[key][k]+=n
    primary_done={day for day, q in byday.items() if q["streams_complete"]==len(STREAMS)}
    complete=(primary_done & pplan)-still_process
    out.update(pcounts,dates_planned=len(ds),dates_complete=len(complete),dates_primary_complete=len(primary_done),
           dates_process_evaluated=len(pplan),next_date=next((day for day in ds if day not in complete),None))
    # Alias for callers requiring a specifically named count of committed raw receipts.
    out["verified_pages"]=out["received_pages"]
    if detail:
        out["by_day"]=[dict(v,day=d,process_evaluated=d in pplan,data_complete=d in complete) for d,v in byday.items()]
        out["by_stream"]=[dict(v,service=STREAMS[s].service,stream=s) for s,v in bystream.items()]
    return out

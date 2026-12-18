"""All procurement/party fixtures are synthetic. No network or credentials."""
import json
import sqlite3
import unittest
from unittest import mock
from g2b.db import connect,observe,stats,verify
from g2b.engine import Session,collect,plan,require_range,smoke,store_page,limits
from g2b.streams import STREAMS,process_stream
from g2b.wire import Wire,SourceError,projection

DAY="2026-12-01"
def stream(kind):
    return next(s for s in STREAMS.values() if s.kind==kind)
class Fake:
    def __init__(self,responses=None):
        self.responses=responses or {}; self.calls=[]
    def get(self,s,d,page=1,size=100,identifier=None):
        self.calls.append((s.id,d,page,size))
        data=self.responses.get(s.id,[])
        if isinstance(data,Exception): raise data
        return len(data),data[(page-1)*size:page*size]

class Core(unittest.TestCase):
    def setUp(self): self.c=connect(":memory:")
    def tearDown(self): self.c.close()
    def session(self,wire,per_run=300,daily=1000):
        return Session(self.c,wire,"fixture",20,per_run,dict.fromkeys(("bids","awards","contracts","standard","process"),daily))

    def test_default_matrix_and_prepared_parameters(self):
        from sionlab_procurement.service import prepare
        from g2b.streams import BUSINESS
        self.assertEqual(len(STREAMS),26)
        self.assertEqual([s.kind for s in STREAMS.values()].count("delete"),4)
        self.assertEqual([s.kind for s in STREAMS.values()].count("change"),4)
        for s in STREAMS.values():
            params={"bsnsDivCd":BUSINESS[s.business][1]} if s.kind=="std_award" else {}
            src,op,q=prepare(s.service,"goods" if s.business=="all" else s.business,s.op,DAY,DAY,params)
            self.assertEqual((src,op),(s.service,s.op))
            if s.kind=="std_contract": self.assertEqual(q["cntrctCnclsBgnDate"],q["cntrctCnclsEndDate"])
            if s.kind=="std_bid": self.assertEqual(q["bidNtceBgnDt"][:8], q["bidNtceEndDt"][:8])

    def test_checkpoint_resume_idempotent_and_missing_page(self):
        s=stream("bid"); f=Fake({s.id:[{"bidNtceNo":"SYN-B-"+str(n),"bidNtceOrd":"000"} for n in range(205)]})
        a=self.session(f,1)
        self.assertEqual(collect(a,"day",DAY,DAY)[0],75)
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],100)
        with self.assertRaises(SourceError): require_range(self.c,DAY,DAY)
        b=self.session(f)
        self.assertEqual(collect(b,"day",DAY,DAY)[0],0)
        verify(self.c); require_range(self.c,DAY,DAY)
        self.assertEqual([p for sid,_,p,_ in f.calls if sid==s.id],[1,2,3])
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],0)
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],205)
        self.assertEqual(self.c.execute("SELECT sum(attempts) FROM quota_usage").fetchone()[0],28)

    def test_revisions_delete_and_observation_clock(self):
        s=stream("contract")
        r={"untyCntrctNo":"SYN-C1","cntrctNm":"demo","cntrctCnclsDate":DAY,
            "thtmCntrctAmt":"1000","totCntrctAmtCrncy":"USD"}
        d={"untyCntrctNo":"SYN-C1","dltDt":DAY+" 09:13"}
        with self.c:
            observe(self.c,s,r,"2026-12-18T00:31Z");observe(self.c,s,r,"2026-12-19T00:31Z")
            observe(self.c,stream("change"),dict(r,thtmCntrctAmt="1200",chgDt="2026-12-02"),"2026-12-19T00:31Z")
            observe(self.c,stream("delete"),d,"2026-12-20T00:31Z")
            observe(self.c,stream("delete"),d,"2026-12-21T00:31Z")
        self.assertEqual(self.c.execute("SELECT count(*) FROM contracts").fetchone()[0],2)
        self.assertEqual(self.c.execute("SELECT count(*) FROM contract_history").fetchone()[0],2)
        old=self.c.execute("SELECT first_seen_utc,last_seen_utc FROM source_records WHERE stream=?",(s.id,)).fetchone()
        self.assertEqual(tuple(old),("2026-12-18T00:31Z","2026-12-19T00:31Z"))
        self.assertEqual(self.c.execute("SELECT count(*) FROM contract_history WHERE event_kind='delete'").fetchone()[0],1)

    def test_contact_projection_and_business_identity(self):
        # Fictional organization, numbers and names, never actual records.
        p=projection({"corpList":"[1^prime^solo^SYN supplier^DO_NOT_KEEP^XX^100^0000000000]",
             "dminsttList":"[1^SYN0^SYN org^type^DO_NOT_KEEP^555]","bidwinnrAdrs":"DO_NOT_KEEP",
             "personOfclNm":"DO_NOT_KEEP","apiKey":"DO_NOT_KEEP","untyCntrctNo":"SYN"})
        self.assertNotIn("DO_NOT_KEEP",json.dumps(p))
        self.assertEqual(p["g2bDemandAgencies"][0]["code"],"SYN0")
        with self.c: observe(self.c,stream("contract"),p,"2026-12-18")
        self.assertEqual(p["g2bBusinessParties"][0]["number_candidate_unverified"],"0000000000")
        self.assertEqual(tuple(self.c.execute("SELECT name,biz_no FROM contract_parties").fetchone()),("SYN supplier",""))
        with self.assertRaises(SourceError): projection({"corpList":"unrecognized"})

    def test_opening_rank_not_award_and_standard_supplement(self):
        r={"bidNtceNo":"SYN-B","bidNtceOrd":"000","opengRank":"1","bidprcCorpNm":"SYN losing bidder","sucsfYn":"N"}
        with self.c:
            observe(self.c,stream("std_award"),r,"t")
            observe(self.c,stream("std_contract"),{"untyCntrctNo":"SYN-C","rprsntCorpNm":"SYN org","rprsntCorpBizrno":"0000000000"},"t")
        self.assertEqual(self.c.execute("SELECT count(*) FROM awards").fetchone()[0],0)
        self.assertEqual(self.c.execute("SELECT actor_role FROM standards WHERE stream_kind='std_award'").fetchone()[0],"opening_only")
        self.assertEqual(self.c.execute("SELECT count(*) FROM contract_parties").fetchone()[0],1)

    def test_drift_recover_and_overlap_never_certified(self):
        s=stream("bid");f=Fake({s.id:[{"bidNtceNo":"SYN"+str(n)} for n in range(101)]})
        self.assertEqual(collect(self.session(f,1),"day",DAY,DAY)[0],75)
        f.responses[s.id].append({"bidNtceNo":"SYN-extra"})
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],1)
        state=self.c.execute("SELECT next_page,restarts FROM collection_state WHERE stream=?",(s.id,)).fetchone()
        self.assertEqual(tuple(state),(1,1))
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],0)
        verify(self.c)

    def test_no_automatic_delete_when_row_disappears(self):
        f=Fake();collect(self.session(f),"day",DAY,DAY)
        self.assertFalse(self.c.execute("SELECT 1 FROM contract_history").fetchone())

    def test_transaction_rolls_back_on_bad_second_item(self):
        s=stream("bid");f=Fake({s.id:[{"bidNtceNo":"SYN"},{}]})
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],1)
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],0)
        verify(self.c)

    def test_failed_calls_count_and_quota_headroom(self):
        s=stream("bid");f=Fake({s.id:SourceError("http_429")})
        ses=self.session(f,daily=1)
        self.assertEqual(collect(ses,"day",DAY,DAY)[0],1)
        self.assertEqual(sum(1 for x in f.calls if STREAMS[x[0]].service=="bids"),1)
        self.assertEqual(self.c.execute("SELECT attempts FROM quota_usage WHERE service='bids'").fetchone()[0],1)

    def test_weekly_day_axis_and_two_intraday_slots(self):
        for t in ["2026-12-13T11:17:00+09:00","2026-12-13T17:17:00+09:00"]:
            plan(self.c,"incremental","2026-12-13","2026-12-13",t,"17:17" in t)
        cycles=dict(self.c.execute("SELECT cycle,count(DISTINCT day) FROM collection_state GROUP BY cycle"))
        self.assertEqual(cycles["slot:2026-12-13T1717:recheck"],7)
        self.assertEqual(cycles["slot:2026-12-13T1117"],1)
        self.assertIn("baseline",cycles)

    def test_wire_filter_before_scrub_rejects_short_page(self):
        r={"corpList":"[1^prime^solo^SYN company^PRIVATE^XX^100^0000000000]","untyCntrctNo":"SYN"}
        def fixture(url,p):
            return {"response":{"header":{"resultCode":"00"},"body":{"pageNo":1,"numOfRows":p["numOfRows"],"totalCount":1,"items":[r.copy()]}}}
        w=Wire(None,fixture); n,rows=w.get(stream("contract"),DAY)
        self.assertEqual(n,1);self.assertNotIn("PRIVATE",json.dumps(rows));self.assertEqual(rows[0]["g2bBusinessParties"][0]["name"],"SYN company")
        def short(url,p):
            d=fixture(url,p);d["response"]["body"]["totalCount"]=17;return d
        with self.assertRaisesRegex(SourceError,"page_count_mismatch"): Wire(None,short).get(stream("contract"),DAY)

    def test_smoke_all_services_including_process(self):
        f=Fake({stream("bid").id:[{"bidNtceNo":"SYN","bidNtceOrd":"000"}]})
        ret,report=smoke(self.session(f),DAY)
        self.assertEqual(ret,0);self.assertEqual(len(report["services"]),5)
        self.assertEqual(len(f.calls),5);self.assertEqual(report["services"]["process"]["outcome"],"reachable_empty")
        self.assertEqual(report["services"]["process"]["scope"],"transport_only")
        self.assertFalse(self.c.execute("SELECT 1 FROM collection_state").fetchone())

    def test_a_b_a_observation_and_per_day_metrics(self):
        s=stream("bid"); r={"bidNtceNo":"SYN1","bidNtceNm":"alpha","bidNtceOrd":"000"}
        f=Fake({s.id:[r,r.copy()]})
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],0)
        q=next(x for x in stats(self.c,DAY)["scans"] if x["stream"]==s.id)
        self.assertEqual((q["source_total"],q["read_rows"],q["metrics"]["distinct_rows"],q["metrics"]["duplicate_rows"]),(2,2,1,1))
        with self.c:
            observe(self.c,s,dict(r,bidNtceNm="beta"),"later")
            observe(self.c,s,r,"later_again")
        rows=self.c.execute("SELECT src FROM observed_transitions ORDER BY id").fetchall()
        self.assertEqual(rows[0][0],rows[-1][0]);self.assertNotEqual(rows[0][0],rows[-2][0])

    def test_conditional_feed_saved_and_resume_is_idempotent(self):
        s=stream("award");ps=process_stream(s.business)
        f=Fake({s.id:[{"bidNtceNo":"SYN-A","bidNtceOrd":"001","fnlSucsfDate":DAY}],
                ps.id:[{"bidNtceNo":"SYN-A","bidNtceOrd":"001","orderPlanNo":"SYN-PLAN"}]})
        self.assertEqual(collect(self.session(f,26),"day",DAY,DAY)[0],75)
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],0)
        self.assertEqual(self.c.execute("SELECT count(*) FROM procurement_process").fetchone()[0],1)
        self.assertEqual(collect(self.session(f),"day",DAY,DAY)[0],0)
        self.assertEqual(len([x for x in f.calls if x[0]==ps.id]),1)

    def test_exhausted_service_can_be_zero_and_no_call_sent(self):
        cfg=dict.fromkeys(("bids","awards","contracts","standard","process"),1);cfg["bids"]=0
        cfg=limits(json.dumps(cfg))
        f=Fake();sess=Session(self.c,f,"fixture",20,20,cfg)
        with self.assertRaisesRegex(SourceError,"daily_budget_exhausted"):
            sess.request(stream("bid"),DAY)
        self.assertFalse(f.calls);self.assertEqual(sess.calls,0)

    def test_shard_guard_is_enforced_when_whole_run_larger(self):
        f=Fake()
        s=stream("bid");sess=Session(self.c,f,"fixture",2,10,dict.fromkeys(("bids","awards","contracts","standard","process"),10))
        sess.request(s,DAY,1);sess.request(s,DAY,2)
        with self.assertRaisesRegex(SourceError,"job_budget_exhausted"):sess.request(s,DAY,2)
        sess.request(s,DAY,3)
        self.assertEqual(len(f.calls),3);verify(self.c)

    def test_contact_only_change_in_audit_not_business_revision(self):
        s=stream("bid");r={"bidNtceNo":"SYN-P","bidNtceNm":"SYN","personOfclNm":"hidden-A"}
        with self.c:
            observe(self.c,s,projection(r),"t1")
            observe(self.c,s,projection(dict(r,personOfclNm="hidden-B")),"t2")
        self.assertEqual(self.c.execute("SELECT count(*) FROM source_records").fetchone()[0],1)
        self.assertEqual(self.c.execute("SELECT count(*) FROM observed_transitions").fetchone()[0],1)
        self.assertEqual(self.c.execute("SELECT count(*) FROM source_fingerprints").fetchone()[0],2)
        saved=self.c.execute("SELECT raw_json FROM source_records").fetchone()[0]
        self.assertNotIn("hidden-",saved); self.assertNotIn("g2bOriginalRowSHA256",saved)

    def test_smoke_prefers_final_award_and_requires_identity_match(self):
        class Check(Fake):
            def get(self,s,d,page=1,size=100,identifier=None):
                if s.kind=="process":
                    if identifier!=("SYN-FINAL","003"):
                        raise SourceError("wrong_process_candidate")
                    return 1,[{"bidNtceNo":"SYN-FINAL","bidNtceOrd":"003","orderPlanNo":"SYN-P"}]
                return super().get(s,d,page,size,identifier)
        f=Check({stream("bid").id:[{"bidNtceNo":"SYN-BID","bidNtceOrd":"000"}],
                 stream("award").id:[{"bidNtceNo":"SYN-FINAL","bidNtceOrd":"003","fnlSucsfDate":DAY}]})
        ret,report=smoke(self.session(f),DAY)
        self.assertEqual(ret,0)
        self.assertEqual(report["services"]["process"]["scope"],"nonempty_identifier_match")

    def test_smoke_tells_failed_wire_from_skipped_process(self):
        from urllib.error import URLError
        from sionlab_procurement.client import Client
        with mock.patch.object(Client,"_fetch",side_effect=URLError(TimeoutError("SYN_URL_SHOULD_NOT_APPEAR"))) as http:
            w=Wire("SYN-FAKE-KEY");w.client.interval=0
            ret,report=smoke(self.session(w),DAY)
        self.assertEqual(ret,1);self.assertEqual(http.call_count,4)
        for service in ("awards","bids","contracts","standard"):
            r=report["services"][service]
            self.assertEqual((r["reason"],r["stage"],r["admitted_attempts"],r["wire_attempts"]),
                    ("network_timeout","native_https",1,1))
            self.assertIsInstance(r["wire_ms"],int)
        r=report["services"]["process"]
        self.assertEqual((r["outcome"],r["stage"],r["admitted_attempts"],r["wire_attempts"],r["wire_ms"]),
                         ("not_attempted","prerequisite",0,0,None))
        self.assertNotIn("SYN_URL_SHOULD_NOT_APPEAR",json.dumps(report))
        self.assertEqual(tuple(self.c.execute("SELECT admitted_attempts,wire_attempts,stage FROM smoke_diagnostics WHERE service='process'").fetchone()),
                         (0,0,"prerequisite"))
        self.assertEqual(self.c.execute("SELECT sum(attempts) FROM quota_usage").fetchone()[0],4)

    def test_safe_native_reasons_are_finite_no_source_text(self):
        import errno
        import socket
        import ssl
        from urllib.error import HTTPError,URLError
        from sionlab_procurement.client import Client
        from g2b.wire import transport_reason,native_reason
        cases=[
            (URLError(socket.gaierror(-2,"SYN DNS DETAILS")),"dns_resolution_failed"),
            (URLError(ssl.SSLCertVerificationError("SYN TLS DETAILS")),"tls_validation_failed"),
            (ssl.SSLError("SYN TLS DETAILS"),"tls_protocol_error"),
            (ConnectionRefusedError(),"connection_refused"),
            (OSError(errno.ENETUNREACH,"SYN"),"network_unreachable"),
            (URLError(ConnectionResetError()),"connection_reset"),
            (URLError("SYN UNTRUSTED ROUTE"),"network_error"),
        ]
        for exc,reason in cases:
            self.assertEqual(transport_reason(exc),reason)
        self.assertEqual(native_reason("https://example.invalid/?secret=SYN"),"upstream_error_unspecified")
        self.assertEqual(native_reason("missing_or_invalid_total_count"),"missing_or_invalid_total_count")
        self.assertEqual(native_reason("transport_error"),"transport_error")
        self.assertEqual(native_reason("api_error_30"),"api_error_30")
        for fake_response,reason,stage in (
            ({"ok":False,"reason":"untrusted_source_text_123"},"upstream_error_unspecified","response_validate"),
            ({"ok":False,"reason":"invalid_json_response"},"invalid_json_response","response_decode"),
            ({"response":{"header":{"resultCode":"00"},"body":{"items":[]}}},"missing_or_invalid_total_count","response_validate"),
        ):
            with mock.patch.object(Client,"_fetch",return_value=fake_response):
                w=Wire("SYN-FAKE-KEY")
                with self.assertRaisesRegex(SourceError,reason): w.get(stream("contract"),DAY)
                self.assertEqual(w.diagnostic["stage"],stage)
        with mock.patch.object(Client,"_fetch",side_effect=HTTPError("https://example.invalid/?secret=SYN",429,"SYN",None,None)):
            w=Wire("SYN-FAKE-KEY")
            with self.assertRaisesRegex(SourceError,"http_429"): w.get(stream("contract"),DAY)
            self.assertEqual(w.diagnostic["stage"],"native_https")

    def test_invalid_query_does_not_enter_transport(self):
        from sionlab_procurement.client import Client
        with mock.patch.object(Client,"_fetch",side_effect=AssertionError("unreachable")) as http:
            w=Wire("SYN-FAKE-KEY")
            with self.assertRaisesRegex(SourceError,"upstream_query_rejected"):
                w.get(stream("contract"),DAY,0)
        self.assertFalse(http.called)
        self.assertEqual(w.diagnostic,{"wire_attempts":0,"wire_ms":None,"stage":"request_parameters"})

if __name__=="__main__":
    unittest.main()

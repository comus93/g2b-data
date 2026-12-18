"""Offline tests; no source credentials, network, filesystem or Drive."""
import json
import unittest
from unittest import mock
from g2b.db import connect,verify
from g2b.engine import Session,SERVICES,collect,fair_snapshot
from g2b.streams import STREAMS
from g2b.wire import Wire,SourceError

DAY="2026-12-17"
BID=next(s for s in STREAMS.values() if s.kind=="bid")
AWARD=next(s for s in STREAMS.values() if s.kind=="award")

class Source:
    def __init__(self,errors=None,award=False,n_bids=0):
        self.calls=[]
        self.errors={k:list(v) for k,v in (errors or {}).items()}
        self.award=award
        self.n_bids=n_bids
    def get(self,s,day,page,size,identifier):
        self.calls.append((s,day,page,size,identifier))
        for key in ((s.id,page),s.service):
            if self.errors.get(key):
                raise SourceError(self.errors[key].pop(0))
        if self.award and s==AWARD:
            return 1,[{"bidNtceNo":"SYN-A","bidNtceOrd":"000","fnlSucsfDate":DAY}]
        if s.kind=="process":
            return 1,[{"bidNtceNo":identifier[0],"bidNtceOrd":identifier[1]}]
        if s==BID:
            lo=(page-1)*size
            return self.n_bids,[{"bidNtceNo":"SYN-B"+str(i)} for i in range(lo,min(lo+size,self.n_bids))]
        return 0,[]

class Fair(unittest.TestCase):
    def setUp(self):self.c=connect(":memory:")
    def tearDown(self):self.c.close()
    def run_day(self,f,cap=120):
        s=Session(self.c,f,"day",20,cap,dict.fromkeys(SERVICES,120),
                  fail_fast=True,transport_retries=8,fair_source=True)
        result,data=collect(s,"day",DAY,DAY)
        verify(self.c)
        return s,result,data

    def test_bid_circuit_rotates_other_families_and_uses_real_fixture_award(self):
        f=Source({"bids":["network_timeout","connection_reset"]},award=True)
        s,code,data=self.run_day(f)
        self.assertEqual((code,data["reason"]),(75,"transport_circuit_open"))
        self.assertEqual(s.transport_retries,1)
        self.assertEqual(s.service_circuits,{"bids":"connection_reset"})
        self.assertEqual(s.service_attempts,{"bids":2,"awards":4,"contracts":12,"standard":6,"process":1})
        self.assertEqual(tuple(x[0].service for x in f.calls[:4]),("bids","bids","awards","contracts"))
        self.assertEqual(f.calls[0],f.calls[1])
        self.assertEqual(s.calls,self.c.execute("SELECT sum(attempts) FROM quota_usage").fetchone()[0])
        x=fair_snapshot(self.c,DAY)
        self.assertEqual((x["received_pages"],x["received_rows"],x["process_pages"]),(22,1,1))
        self.assertEqual(x["remaining_streams"],dict.fromkeys(SERVICES,0)|{"bids":4})
        self.assertNotIn("SYN",json.dumps(x))

    def test_verified_cursor_resumes_without_refetch(self):
        f=Source({(BID.id,2):["connection_reset","network_timeout"]},n_bids=150)
        _,code,_=self.run_day(f)
        self.assertEqual(code,75)
        self.assertEqual(fair_snapshot(self.c,DAY)["received_rows"],100)
        g=Source(n_bids=150)
        _,code,_=self.run_day(g)
        self.assertEqual(code,0)
        self.assertEqual([t[2] for t in g.calls if t[0]==BID],[2])
        self.assertTrue(all(t[0].service=="bids" for t in g.calls))
        self.assertEqual(fair_snapshot(self.c,DAY)["received_rows"],150)

    def test_all_circuits_do_not_fabricate_progress_or_process_calls(self):
        f=Source(dict.fromkeys(("bids","awards","contracts","standard"),["network_timeout","network_timeout"]))
        s,code,data=self.run_day(f)
        self.assertEqual((code,data["reason"],s.calls,s.transport_retries),(75,"transport_circuit_open",8,4))
        self.assertEqual(fair_snapshot(self.c,DAY)["received_pages"],0)
        self.assertEqual(s.service_attempts["process"],0)
        self.assertEqual(fair_snapshot(self.c,DAY)["remaining_streams"],{"bids":4,"awards":4,"contracts":12,"standard":6,"process":0})

    def test_fatal_error_after_circuit_still_stops_all(self):
        for reason in ("http_401","http_429","api_error_22","api_error_23","daily_budget_exhausted",
                       "invalid_items_shape","missing_page","source_total_drift","page_count_mismatch"):
            with self.subTest(reason=reason):
                c=connect(":memory:");old=self.c;self.c=c
                try:
                    f=Source({"bids":["connection_reset","connection_reset"],"awards":[reason]})
                    s,code,data=self.run_day(f)
                    self.assertEqual((code,data["reason"],s.calls,s.transport_retries),(1,reason,3,1))
                    self.assertEqual(s.service_attempts["contracts"],0)
                finally:
                    c.close();self.c=old

    def test_process_circuit_is_not_complete_even_if_primary_complete(self):
        f=Source({"process":["connection_reset","network_timeout"]},award=True)
        s,code,data=self.run_day(f)
        self.assertEqual((code,data["reason"]),(75,"transport_circuit_open"))
        self.assertEqual(s.service_circuits,{"process":"network_timeout"})
        self.assertEqual(fair_snapshot(self.c,DAY)["received_pages"],26)
        self.assertEqual(fair_snapshot(self.c,DAY)["remaining_streams"]["process"],1)

    def test_massive_healthy_first_stream_cannot_starve_other_services(self):
        f=Source(n_bids=51000,award=True)
        s,code,data=self.run_day(f,cap=35)
        self.assertEqual((code,data["reason"]),(75,"run_budget_exhausted"))
        self.assertEqual([q[0].service for q in f.calls[:20]],["bids"]*20)
        self.assertEqual([q[0].service for q in f.calls[20:25]],["awards","contracts","standard","process","bids"])
        self.assertEqual(f.calls[24][2],21)
        self.assertEqual(sum(s.service_attempts.values()),35)
        self.assertFalse(s.service_circuits)

    def test_provider_transport_text_not_a_typed_native_exception(self):
        from sionlab_procurement.client import Client
        with mock.patch.object(Client,"_fetch",return_value={"ok":False,"reason":"network_timeout"}):
            w=Wire("SYN");w.client.interval=0
            s,code,data=self.run_day(w)
        self.assertEqual((code,data["reason"],s.calls,s.transport_retries),(1,"upstream_error_unspecified",1,0))
        self.assertFalse(s.service_circuits)

    def test_no_implicit_fair_mode_for_backfill_or_no_fail_fast(self):
        with self.assertRaisesRegex(ValueError,"invalid_fair_source_policy"):
            Session(self.c,Source(),"backfill",20,40,dict.fromkeys(SERVICES,120),fail_fast=True,fair_source=True)
        with self.assertRaisesRegex(ValueError,"invalid_fair_source_policy"):
            Session(self.c,Source(),"day",20,40,dict.fromkeys(SERVICES,120),fair_source=True)

if __name__=="__main__":
    unittest.main()

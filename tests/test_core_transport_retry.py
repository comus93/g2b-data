"""Source-free dry-runs for the isolated completed-day retry policy."""
import unittest
from g2b.db import connect, verify
from g2b.engine import Session, collect, SERVICES
from g2b.streams import STREAMS
from g2b.wire import SourceError

DAY="2026-12-17"
BID=next(s for s in STREAMS.values() if s.kind=="bid")

class Source:
    def __init__(self,total,failed):
        self.total=total
        self.failed={k:list(v) for k,v in failed.items()}
        self.calls=[]
    def get(self,s,day,page,size,identifier):
        self.calls.append((s.id,day,page,size,identifier))
        if s!=BID:return 0,[]
        if self.failed.get(page):
            raise SourceError(self.failed[page].pop(0))
        first=(page-1)*size
        return self.total,[{"bidNtceNo":"SYN-R-"+str(n)} for n in range(first,min(first+size,self.total))]

class Retry(unittest.TestCase):
    def setUp(self): self.c=connect(":memory:")
    def tearDown(self): self.c.close()
    def session(self,source,n=8,cap=120,by_service=120):
        return Session(self.c,source,"day",20,cap,dict.fromkeys(SERVICES,by_service),
                       fail_fast=True,transport_retries=n)
    def run_day(self,s):
        return collect(s,"day",DAY,DAY)

    def test_retry_on_page20_does_not_block_page_range_21(self):
        f=Source(2105,{20:["connection_reset"]})
        s=self.session(f)
        self.assertEqual(self.run_day(s)[0],0)
        b=[x for x in f.calls if x[0]==BID.id];pages=[x[2] for x in b]
        self.assertEqual(pages,list(range(1,21))+[20,21,22])
        self.assertEqual(b[19],b[20])
        self.assertEqual((s.transport_retries,s.transport_retry_reasons),(1,{"connection_reset":1}))
        ledger=[tuple(q) for q in self.c.execute("SELECT first_page,last_page,attempts FROM call_shards WHERE service='bids'")]
        self.assertIn((1,20,20),ledger);self.assertIn((20,20,1),ledger);self.assertIn((21,40,2),ledger)
        self.assertEqual(s.calls,self.c.execute("SELECT sum(attempts) FROM quota_usage").fetchone()[0])
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],2105)
        verify(self.c)

    def test_failed_retry_leaves_last_verified_cursor_and_exposes_typed_cause(self):
        f=Source(555,{2:["connection_reset","network_timeout"]})
        s=self.session(f)
        rc,info=self.run_day(s)
        self.assertEqual((rc,info["reason"],s.calls,s.transport_retries),(1,"network_timeout",3,1))
        row=self.c.execute("SELECT expected,observed,next_page,status FROM collection_state WHERE stream=?",(BID.id,)).fetchone()
        self.assertEqual(tuple(row),(555,100,2,"blocked"))
        self.assertEqual([b[2] for b in f.calls],[1,2,2])
        verify(self.c)

    def test_global_cap_of_eight_and_exact_one_per_page(self):
        f=Source(999,{i:["connection_reset"] for i in range(1,11)})
        s=self.session(f)
        rc,info=self.run_day(s)
        self.assertEqual((rc,info["reason"],s.calls,s.transport_retries),(1,"connection_reset",17,8))
        self.assertEqual([b[2] for b in f.calls],[p for p in range(1,9) for _ in range(2)]+[9])
        verify(self.c)

    def test_budget_denied_recovery_not_counted_or_sent(self):
        for cap,service in ((1,120),(120,1)):
            with self.subTest(cap=cap,service=service):
                c=connect(":memory:");old=self.c;self.c=c
                try:
                    f=Source(1,{1:["network_timeout"]})
                    s=self.session(f,cap=cap,by_service=service)
                    self.assertEqual(self.run_day(s)[0],1)
                    self.assertEqual((s.calls,len(f.calls),s.transport_retries),(1,1,0))
                    self.assertEqual(c.execute("SELECT sum(attempts) FROM quota_usage").fetchone()[0],1)
                finally:
                    c.close();self.c=old

    def test_no_retry_on_auth_provider_rate_response_shape_or_drift(self):
        for reason in ("http_401","http_429","api_error_22","api_error_23","api_error_30","invalid_items_shape",
                       "source_total_drift","missing_page","page_count_mismatch","dns_resolution_failed"):
            with self.subTest(reason=reason):
                c=connect(":memory:");old=self.c;self.c=c
                try:
                    f=Source(1,{1:[reason]});s=self.session(f)
                    rc,info=self.run_day(s)
                    self.assertEqual((rc,info["reason"],s.calls,s.transport_retries),(1,reason,1,0))
                    self.assertEqual(c.execute("SELECT count(*) FROM page_receipts").fetchone()[0],0)
                finally:
                    c.close();self.c=old

    def test_ordinary_day_unchanged_and_non_day_opt_in_rejected(self):
        f=Source(1,{1:["connection_reset"]});s=self.session(f,n=0)
        self.assertEqual(self.run_day(s)[0],1);self.assertEqual(len(f.calls),1)
        for mode,fail_fast,n in (("day",False,1),("smoke",True,1),("day",True,9)):
            with self.assertRaisesRegex(ValueError,"invalid_transport_retry_policy"):
                Session(self.c,f,mode,20,120,dict.fromkeys(SERVICES,120),fail_fast=fail_fast,transport_retries=n)

if __name__=="__main__":
    unittest.main()

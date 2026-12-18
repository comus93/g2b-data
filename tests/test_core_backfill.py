"""Offline synthetic dry-runs; no HTTP, Drive, files, identifiers or secrets."""
import sqlite3
import unittest
from unittest import mock
from g2b.db import connect,backfill_summary,verify
from g2b.engine import Session,collect,require_range,SERVICES
from g2b.guard import RunGuard,Pause
from g2b.streams import STREAMS
from g2b.wire import SourceError
from g2b.__main__ import checked_pause

START="2026-09-19"
SECOND="2026-09-20"
END="2026-12-17"

class Fixture:
    def __init__(self,map_=None):
        self.calls=[]
        self.data=map_ or {}
    def get(self,s,day,page=1,size=100,identifier=None):
        self.calls.append((s.kind,day,page))
        if s.kind=="process" and identifier and ("process",None) not in self.data:
            n,ord_=identifier
            return 1,[{"bidNtceNo":n,"bidNtceOrd":ord_,"orderPlanNo":"SYN-PROC"}]
        found=self.data.get((s.id,day),[])
        if isinstance(found,Exception): raise found
        return len(found),found[(page-1)*size:page*size]

BID=next(s for s in STREAMS.values() if s.kind=="bid")
AWARD=next(s for s in STREAMS.values() if s.kind=="award")

class Backfill(unittest.TestCase):
    def setUp(self):
        self.c=connect(":memory:")
    def tearDown(self):
        self.c.close()
    def session(self,f,cap,guard=None):
        return Session(self.c,f,"backfill",20,cap,dict.fromkeys(SERVICES,10000),guard)
    def run_chunk(self,f,cap,start=START,end=END,guard=None):
        return collect(self.session(f,cap,guard),"backfill",start,end)

    def test_last_90_days_complete_with_40_page_calls_without_repeating(self):
        f=Fixture()
        report=None
        for x in range(60):
            rc,report=self.run_chunk(f,40)
            q=backfill_summary(self.c,START,END)
            if x==0:
                self.assertEqual((q["dates_planned"],q["streams_planned"],q["streams_complete"],
                                  q["received_pages"],q["received_rows"],q["dates_complete"]),
                                 (90,2340,40,40,0,1))
                self.assertEqual(q["remaining_pages_lower_bound"],2300)
                self.assertEqual(q["next_date"],SECOND)
            if rc==0:break
            self.assertEqual((rc,report["reason"]),(75,"run_budget_exhausted"))
        self.assertEqual(rc,0)
        calls_before=len(f.calls)
        self.assertEqual(calls_before,2340)
        q=backfill_summary(self.c,START,END,detail=True)
        self.assertEqual((q["dates_complete"],q["dates_primary_complete"],q["dates_process_evaluated"],q["streams_complete"]),(90,90,90,2340))
        self.assertEqual(len(q["by_stream"]),26)
        self.assertEqual(self.run_chunk(f,40)[0],0)
        self.assertEqual(len(f.calls),calls_before)
        with self.c:self.c.execute("DELETE FROM baseline_process_plan WHERE day=?",(START,))
        with self.assertRaisesRegex(SourceError,"range_incomplete"): require_range(self.c,START,END)

    def test_high_volume_date_over_one_shard_resumes_without_refetch(self):
        s=next(x for x in STREAMS.values() if x.kind=="std_contract")
        n=2405
        f=Fixture({(s.id,START):[{"untyCntrctNo":"SYN-STD-"+str(i)} for i in range(n)]})
        rc,info=self.run_chunk(f,40,START,START)
        self.assertEqual((rc,info["reason"]),(75,"run_budget_exhausted"))
        p=backfill_summary(self.c,START,START,detail=True)
        detail=next(x for x in p["by_stream"] if x["stream"]==s.id)
        self.assertEqual((detail["received_rows"],detail["received_pages"],detail["known_remaining_pages"]),(1900,19,6))
        self.assertEqual(self.run_chunk(f,40,START,START)[0],0)
        pages=[page for kind,_,page in f.calls if kind=="std_contract"]
        self.assertEqual(pages,list(range(1,26)))
        self.assertLessEqual(self.c.execute("SELECT max(attempts) FROM call_shards").fetchone()[0],20)
        self.assertEqual(backfill_summary(self.c,START,START)["received_rows"],n)
        verify(self.c)

    def test_backfill_resumes_volatile_window_next_kst_day_from_page_one(self):
        f=Fixture({(BID.id,START):[{"bidNtceNo":"SYN"+str(i)} for i in range(101)]})
        with mock.patch("g2b.engine.kst_day",return_value="2026-12-18"):
            self.assertEqual(self.run_chunk(f,1,START,START)[0],75)
            f.data[(BID.id,START)].append({"bidNtceNo":"SYN-LATE"})
            rc,x=self.run_chunk(f,40,START,START)
            self.assertEqual((rc,x["reason"]),(75,"volatile_page_reset"))
            self.assertEqual([p for kind,_,p in f.calls if kind=="bid"][:2],[1,2])
            verify(self.c)
            row=self.c.execute("SELECT next_page,expected,restart_kst_day FROM collection_state WHERE stream=?",(BID.id,)).fetchone()
            self.assertEqual(tuple(row),(1,None,"2026-12-18"))
            before=len(f.calls)
            self.assertEqual(self.run_chunk(f,40,START,START)[0],75)
            self.assertEqual(len(f.calls),before)
        with mock.patch("g2b.engine.kst_day",return_value="2026-12-19"):
            rc,_=self.run_chunk(f,40,START,START)
        self.assertEqual(rc,0)
        self.assertEqual([p for _,_,p in f.calls[-2:]],[1,2])
        verify(self.c)

    def test_auth_error_is_fatal_not_mislabeled_checkpoint(self):
        f=Fixture({(BID.id,START):SourceError("http_401")})
        rc,info=self.run_chunk(f,40,START,END)
        self.assertEqual((rc,info["reason"],len(f.calls)),(1,"http_401",1))
        self.assertEqual(backfill_summary(self.c,START,END)["dates_complete"],0)

    def test_process_yields_to_primary_but_runs_before_all_days_seal(self):
        f=Fixture({(AWARD.id,START):[{"bidNtceNo":"SYN-A","bidNtceOrd":"003","fnlSucsfDate":START}]})
        self.assertEqual(self.run_chunk(f,26,START,SECOND)[0],75)
        x=backfill_summary(self.c,START,SECOND)
        self.assertEqual((x["dates_primary_complete"],x["dates_complete"],x["process_pending"]),(1,0,1))
        before=len(f.calls)
        self.assertEqual(self.run_chunk(f,4,START,SECOND)[0],75)
        self.assertEqual(f.calls[before][0],"process")
        self.assertEqual(len(f.calls)-before,4)
        x=backfill_summary(self.c,START,SECOND)
        self.assertEqual((x["dates_primary_complete"],x["dates_complete"],x["process_complete"],x["process_pages"]),(1,1,1,1))
        self.assertEqual(self.run_chunk(f,40,START,SECOND)[0],0)
        verify(self.c)

    def test_cooperative_deadline_preserves_receipts_and_avoids_next_call(self):
        f=Fixture()
        with mock.patch("g2b.guard.monotonic_ns",side_effect=[0,0,10_000_000_000]):
            g=RunGuard(max_seconds=1)
            g.bind(self.c)
            with self.assertRaisesRegex(Pause,"run_time_limit"):
                self.run_chunk(f,40,START,START,g)
        self.assertEqual(len(f.calls),1)
        self.assertEqual(backfill_summary(self.c,START,START)["received_pages"],1)
        self.assertEqual(checked_pause(self.c,"run_time_limit")[0],75)

    def test_growth_cap_rolls_back_whole_oversized_page(self):
        v=lambda i: {"bidNtceNo":"SYN"+str(i)}
        f=Fixture({(BID.id,START):[v(i) for i in range(200)]})
        self.assertEqual(self.run_chunk(f,1,START,START)[0],75)
        old_pages=self.c.execute("PRAGMA page_count").fetchone()[0]
        step=self.c.execute("PRAGMA page_size").fetchone()[0]
        f.data[(BID.id,START)][199]["SYN_payload"]="X"*(1024*1024)
        g=RunGuard(max_growth_bytes=65536,max_db_bytes=512*1024**2);g.bind(self.c)
        with self.assertRaises(sqlite3.Error) as err:
            self.run_chunk(f,40,START,START,g)
        self.assertEqual(g.database_pause(err.exception),"run_growth_limit")
        self.assertEqual(checked_pause(self.c,g.space_reason)[0],75)
        self.assertLessEqual(self.c.execute("PRAGMA page_count").fetchone()[0],old_pages+65536//step)
        self.assertEqual(backfill_summary(self.c,START,START)["received_rows"],100)
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],100)

    def test_absolute_cap_does_not_admit_at_the_limit(self):
        f=Fixture()
        # Populate ledger first; this imitates the next action opening a DB at cap.
        self.assertEqual(self.run_chunk(f,1,START,START)[0],75)
        size=self.c.execute("PRAGMA page_count").fetchone()[0]*self.c.execute("PRAGMA page_size").fetchone()[0]
        g=RunGuard(max_db_bytes=size);g.bind(self.c)
        with self.assertRaisesRegex(Pause,"max_reached"):
            self.run_chunk(f,40,START,START,g)
        self.assertEqual(len(f.calls),1)
        verify(self.c)

    def test_receipts_detect_count_or_page_gap_and_private_source_hashes(self):
        row={"bidNtceNo":"SYN-TWIN"}
        f=Fixture({(BID.id,START):[dict(row,g2bOriginalRowSHA256=f"{i:064x}") for i in range(101)]})
        self.assertEqual(self.run_chunk(f,40,START,START)[0],0)
        self.assertEqual(backfill_summary(self.c,START,START)["received_rows"],101)
        self.assertEqual(self.c.execute("SELECT count(*) FROM bids").fetchone()[0],1)
        self.assertEqual(self.c.execute("SELECT count(*) FROM source_fingerprints").fetchone()[0],101)
        t=self.c.execute("SELECT id FROM collection_state WHERE stream=?",(BID.id,)).fetchone()[0]
        with self.c:
            self.c.execute("DELETE FROM page_metrics WHERE task=? AND page=2",(t,))
            self.c.execute("UPDATE page_receipts SET page=3 WHERE task=? AND page=2",(t,))
        with self.assertRaisesRegex(SourceError,"checkpoint_invariant_failure"):verify(self.c)

if __name__=="__main__":
    unittest.main()

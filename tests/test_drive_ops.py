import hashlib
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime
from pathlib import Path
from ops.drive import Drive,Problem,Remote,TAG,dig,new_db
from ops.run import KST,window,execute,reserve,account

def md(data): return hashlib.md5(data).hexdigest()
class LocalDrive(Drive):
    """Synthetic in-memory Drive model. Never contacts a provider/reads credentials."""
    def __init__(self,path):
        super().__init__("not-a-token","fixed","folder","live")
        self.store={"r0":path.read_bytes()};self.head="r0";self.pins=set()
        self.props0={"collector":TAG,"role":"live"}
        self.inject="";self.published=0;self.shared=False;self.parent0="folder"
    def meta(self):
        data=self.store[self.head]
        return dict(id=self.id,name=self.name,parents=[self.parent0],ownedByMe=True,trashed=False,
                      capabilities={"canEdit":True},permissions=[{"type":"user","role":"writer" if self.shared else "owner"}],
                      md5Checksum=md(data),size=str(len(data)),headRevisionId=self.head,
                      appProperties=dict(self.props0))
    def rev(self,rid):
        if rid not in self.store:raise Remote(404)
        data=self.store[rid]
        return {"id":rid,"md5Checksum":md(data),"size":str(len(data)),"keepForever":rid in self.pins}
    def request(self,method,url,*,data=None,params=None,headers=None,stream=None):
        rid=url.split("/")[-1];isrev="/revisions/" in url
        if method=="GET" and stream is not None:
            stream=Path(stream)
            stream.write_bytes(self.store[rid if isrev else self.head])
            return 200,{},{}
        if method=="PATCH" and isrev:
            self.pins.add(rid)
            if self.inject=="lost-pin":
                self.inject="";raise Problem("pin accepted response lost")
        elif method=="PATCH" and not isrev: self.props0.update(data["appProperties"])
        elif method=="DELETE" and rid!=self.head:
            self.pins.remove(rid);del self.store[rid]
        else: raise AssertionError("unexpected mock call")
        return 200,{},{}
    def upload(self,path,**kw):
        if self.inject=="before":
            raise Problem("transport failed before first byte")
        self.published+=1;self.head="r"+str(self.published)
        val=Path(path).read_bytes()
        self.store[self.head]=(b"unreadable-head" if self.inject=="corrupt" else val)
        if self.inject=="after":self.inject="";raise Problem("lost acknowledgement")

class DriveTests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup)
        self.a=Path(self.t.name)/"good.db";new_db(self.a)
        self.d=LocalDrive(self.a)
        self.b=Path(self.t.name)/"candidate.db";new_db(self.b)
        self.change(1)
    def change(self,n):
        with sqlite3.connect(self.b) as db:
            db.execute("CREATE TABLE IF NOT EXISTS samples(i INTEGER)")
            db.execute("INSERT INTO samples VALUES (?)",(n,))
    def test_canonical_id_and_redownload(self):
        original=self.d.meta();self.d.publish(self.b,original)
        self.assertEqual(self.d.id,"fixed");self.assertIn("r0",self.d.pins)
        self.assertEqual(self.d.meta()["md5Checksum"],dig(self.b))
        self.assertEqual(self.d.props0["pendingGood"],"")
    def test_latest_unreadable_after_first_publish_recoverable_without_prior_receipt(self):
        original=self.d.meta();self.d.inject="corrupt"
        with self.assertRaises(Problem): self.d.publish(self.b,original)
        self.assertEqual(self.d.props0["pendingGood"],"r0");self.assertIn("r0",self.d.pins)
        self.assertEqual(self.d.published,1)
        self.d.inject=""
        with self.assertRaises(Problem):self.d.restore(self.b,self.d.meta(),"wrong")
        self.assertEqual(self.d.published,1)
        self.d.restore(self.b,self.d.meta(),self.d.head)
        self.assertEqual(self.d.meta()["md5Checksum"],dig(self.a))
        self.assertEqual(self.d.props0["pendingGood"],"")
        self.assertNotIn("r1",self.d.pins,"a corrupt head must not become a known-good backup")
    def test_failed_before_commit_and_lost_pin_ack(self):
        for inject in ("before","lost-pin"):
            self.d=LocalDrive(self.a);self.d.inject=inject
            with self.assertRaises(Problem):self.d.publish(self.b,self.d.meta())
            self.assertEqual(self.d.head,"r0")
            self.assertEqual(self.d.props0["pendingGood"],"r0")
            self.d.restore(self.a,self.d.meta(),"r0")
            self.assertEqual(self.d.published,0)
    def test_lost_success_ack_does_not_double_write(self):
        self.d.inject="after";m=self.d.publish(self.b,self.d.meta())
        self.assertEqual(self.d.published,1);self.assertEqual(m["md5Checksum"],dig(self.b))
    def test_unrelated_existing_pin_not_pruned(self):
        self.d.pins.add("r0")
        for n in range(1,6):
            self.change(n);self.d.publish(self.b,self.d.meta())
        self.assertIn("r0",self.d.pins)
        self.assertLessEqual(len(set(self.d.pins)-{"r0"}),2)
    def test_external_change_refused_and_recovery_does_not_touch_unverified_head(self):
        first=self.d.meta();self.d.upload(self.b)
        with self.assertRaises(Problem):self.d.publish(self.a,first)
        with self.assertRaises(Problem):self.d.restore(self.b,first,"r0")
        self.assertEqual(self.d.published,1)
    def test_wrong_folder_or_shared_file_denied(self):
        for prop,value in (("parent0","wrong"),("shared",True)):
            self.d=LocalDrive(self.a);setattr(self.d,prop,value)
            with self.assertRaises(Problem):self.d.publish(self.b,self.d.meta())
            self.assertEqual(self.d.published,0)
    def test_conservative_quota_reserve_survives_crash_and_refunds_only_after_accounting(self):
        limits={s:100 for s in ("bids","awards","contracts","standard","process")}
        day="2026-12-18"; base=self.d.meta()
        n,old,actual,used=reserve(self.d,base,self.a,day,limits,20,10)
        self.assertEqual(n,20);self.assertEqual(set(actual.values()),{20})
        self.assertEqual(self.d.props0["quotaBooked"],"20,20,20,20,20")
        # Lost collector => next invocation sees these reserved attempts even with unchanged DB.
        n,old,actual,used=reserve(self.d,base,self.a,day,limits,20,10)
        self.assertEqual(used,[20]*5)
        with sqlite3.connect(self.a) as c:
            c.execute("CREATE TABLE quota_usage(kst_day,service,attempts)")
            c.execute("INSERT INTO quota_usage VALUES(?,?,?)",(day,"bids",3))
        account(self.d,self.a,day,old,actual,used)
        self.assertEqual(self.d.props0["quotaBooked"],"23,20,20,20,20")
    def test_block_before_secret_access_and_wrong_restore_requires_exact_confirmation(self):
        import os
        valid=dict(GITHUB_REPOSITORY="comus93/g2b-data",GITHUB_REF="refs/heads/main",GITHUB_SHA="a"*40,
              G2B_CHECKED_HEAD="a"*40,G2B_RELEASE_SHA="b"*40,GITHUB_RUN_ATTEMPT="1",
              GITHUB_EVENT_NAME="workflow_dispatch")
        with patch.dict(os.environ,valid,clear=True), patch.object(Drive,"from_env",side_effect=AssertionError("unexpected credentials")):
            with self.assertRaises(Problem):
                execute("bootstrap",self.a,datetime(2026,12,18,10,tzinfo=KST),"morning")
        self.d.publish(self.b,self.d.meta())
        m=self.d.meta()
        with self.assertRaises(Problem):self.d.restore(self.b,m,None)
    def test_sunday_evening_and_other_slots(self):
        sun=datetime(2026,12,20,17,25,tzinfo=KST)
        self.assertTrue(window(sun,"evening")[2]);self.assertFalse(window(sun,"morning")[2])
        with self.assertRaises(Problem):window(sun.replace(hour=13),"evening")

if __name__=="__main__":unittest.main()

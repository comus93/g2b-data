"""Exact-target deployment gates exercised with synthetic storage only."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import os
import tempfile
import unittest
from unittest.mock import patch
from ops.drive import API,UPLOAD,Drive,Problem,Remote,dig
from ops.run import execute, KST
from datetime import datetime
from test_drive_ops import LocalDrive

class Endpoint(LocalDrive):
    def __init__(self,path,role,exists=None,public=False):
        super().__init__(path)
        self.created=0; self.role=role; self.public=public;self.redirected=False
        self.reads=[]
        self.id=role+"-opaque-unit"
        self.base=API+"/"+self.id
        self.name="g2b.db" if role=="live" else "g2b-canary.sqlite"
        self.props0["role"]=role
        if exists is None: self.store.clear()
        elif exists=="unknown": self.props0["collector"]="unknown"
        elif exists=="present_wrong_parent": self.parent0="wrong"
    def meta(self):
        if not self.store: raise Remote(404)
        return super().meta()
    def request(self,method,url,**kwargs):
        if url==API+"/folder":
            assert method=="GET"
            self.reads.append("folder")
            m=dict(id="folder",mimeType="application/vnd.google-apps.folder",
                   shared=self.public,trashed=False,ownedByMe=True,
                   permissions=[{"type":"user","role":"owner"}],capabilities={"canAddChildren":True})
            return 200,{},m
        return super().request(method,url,**kwargs)
    def upload(self,path,create=False):
        if create:
            if self.store: raise Remote(409)
            self.head="r0";self.store={"r0":path.read_bytes()};self.created+=1
        else: super().upload(path)

class UatTests(unittest.TestCase):
    def setUp(self):
        from ops.drive import new_db
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.path=Path(t.name)/"g2b.db";p=Path(t.name)/"empty.db";new_db(p);self.seed=p
        self.live=Endpoint(p,"live");self.canary=Endpoint(p,"canary")
        self.env=dict(GITHUB_REPOSITORY="comus93/g2b-data",GITHUB_REF="refs/heads/main",GITHUB_SHA="a"*40,
                      G2B_CHECKED_HEAD="a"*40,G2B_RELEASE_SHA="b"*40,GITHUB_RUN_ATTEMPT="1",GITHUB_EVENT_NAME="push",
                      G2B_DRIVE_UAT_APPROVED="true",G2B_DRIVE_UAT_REQUEST="true")
    def go(self,extra=None):
        env=self.env|dict(extra or {})
        out=StringIO()
        with patch.dict(os.environ,env,clear=True),patch.object(Drive,"configured_pair",return_value={"live":self.live,"canary":self.canary}),redirect_stdout(out):
            execute("drive-uat",self.path,datetime(2026,12,18,13,tzinfo=KST),"morning")
        return out.getvalue()
    def test_live_created_only_canary_writes_restored_same_content(self):
        output=self.go()
        self.assertEqual((self.live.created,self.live.published,self.live.pins),(1,0,set()))
        self.assertEqual((self.canary.created,self.canary.published),(1,2))
        self.assertEqual(self.live.meta()["md5Checksum"],self.canary.meta()["md5Checksum"])
        self.assertIn("canonical head remained unchanged",output)
        self.assertNotIn("opaque-unit",output)
    def test_existing_live_pristine_is_read_only(self):
        self.live=Endpoint(self.seed,"live","known")
        self.go()
        self.assertEqual((self.live.created,self.live.published,self.live.pins),(0,0,set()))
    def test_unknown_or_wrong_parent_never_writes_either_file(self):
        for state in ("unknown","present_wrong_parent"):
            self.live=Endpoint(self.seed,"live",state)
            with self.assertRaises(Problem):self.go()
            self.assertEqual((self.live.created,self.canary.created,self.canary.published),(0,0,0))
    def test_public_parent_or_existing_canary_is_never_mutated(self):
        self.live.public=True
        with self.assertRaises(Problem):self.go()
        self.assertEqual((self.live.created,self.canary.created),(0,0))
        self.live.public=False
        self.canary=Endpoint(self.seed,"canary","known")
        with self.assertRaises(Problem):self.go()
        self.assertEqual((self.live.created,self.canary.published),(0,0))
    def test_disallow_collection_gates_api_token_manual_and_reruns(self):
        for extra in ({"DATA_GO_KR_API_KEY":"fake"},{"G2B_MUTATION_APPROVED":"true"},
                      {"G2B_BOOTSTRAP_APPROVED":"true"},{"G2B_SCHEDULE_ENABLED":"true"},
                      {"G2B_DRIVE_UAT_REQUEST":""},{"GITHUB_EVENT_NAME":"workflow_dispatch"},
                      {"GITHUB_RUN_ATTEMPT":"2"}):
            with self.assertRaises(Problem):self.go(extra)
        self.assertEqual((self.live.created,self.canary.created),(0,0))
    def test_wrong_private_folder_digest_denied_before_refresh(self):
        env=dict(G2B_DRIVE_FOLDER_ID="different-private-folder",G2B_DRIVE_FILE_ID="prod",G2B_DRIVE_CANARY_ID="test")
        with patch.dict(os.environ,env,clear=True), patch("ops.drive.build_opener",side_effect=AssertionError("unexpected OAuth")):
            with self.assertRaisesRegex(Problem,"not the exact owner-authorized"):
                Drive.configured_pair(expected_parent_sha256="0"*64)

    def test_resumable_create_encodes_exact_reserved_id_and_parent(self):
        calls=[]
        def request(method,url,**kw):
            calls.append((method,url,kw))
            return (200,{"Location":UPLOAD+"?upload_id=fake"},{} ) if method=="POST" else (201,{}, {})
        p=Drive("dummy-token","fixed","folder","live")
        p.request=request
        p.upload(self.seed,create=True)
        self.assertEqual(len(calls),2)
        method,url,d=calls[0]
        self.assertEqual((method,url),("POST",UPLOAD))
        self.assertEqual(d["data"]["id"],"fixed")
        self.assertEqual(d["data"]["parents"],["folder"])

if __name__=="__main__": unittest.main()

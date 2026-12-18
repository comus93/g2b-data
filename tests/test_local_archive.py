"""Synthetic archive verification only; no live MCSVR, providers or credential reads."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import tarfile
import tempfile
import unittest
from ops.local_archive import (Guard,MANIFEST,backup,compress,exact_member,extract_checked,
                               make_manifest,payload_paths,tar_info)
from ops.local_common import DB,Stop

class ArchiveTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.root=Path(t.name);self.scope=self.root/"case";self.scope.mkdir()
        self.guard=Guard(self.scope,1,1024**3,60)
        self.db=self.scope/DB
        with sqlite3.connect(self.db) as d:
            d.execute("CREATE TABLE synthetic_test(v INTEGER)")
            d.execute("INSERT INTO synthetic_test VALUES (42)")
        self.raw=self.scope/"raw"/"bids"/"2026-12-10"/"GetBid--goods.jsonl"
        self.raw.parent.mkdir(parents=True)
        self.raw.write_text('{"synthetic":true}\n')
        self.rec=self.scope/"recovery"/"bids"/"test-tail.bin"
        self.rec.parent.mkdir(parents=True)
        self.rec.write_bytes(b"synthetic partial tail")
        self.dest=self.scope/"sterile";self.dest.mkdir()

    def test_coherent_snapshot_raw_restore_and_recovery_are_byte_exact(self):
        sp=self.scope/"snapshot.sqlite"
        backup(self.db,sp,self.guard)
        orig=self.db.read_bytes()
        paths=[(DB,sp,sp.stat().st_size),*payload_paths(self.scope)]
        m=make_manifest(paths,self.guard)
        a=self.scope/"batch.tar.gz"
        compress(a,paths,m,self.guard)
        result,total=extract_checked(a,self.dest,self.guard)
        self.assertEqual(result,m)
        self.assertEqual(total,sum(x["size"] for x in m["files"]))
        self.assertEqual((self.dest/self.raw.relative_to(self.scope)).read_bytes(),self.raw.read_bytes())
        self.assertEqual((self.dest/self.rec.relative_to(self.scope)).read_bytes(),self.rec.read_bytes())
        with sqlite3.connect(self.dest/DB) as d:
            self.assertEqual(d.execute("SELECT v FROM synthetic_test").fetchone(),(42,))
        self.assertEqual(self.db.read_bytes(),orig)
        self.assertTrue(self.raw.exists());self.assertTrue(self.rec.exists())

    def test_rejects_outside_range_or_traversal(self):
        for bad in ("../evil","/raw/bids/2026-12-10/x.jsonl",
                    "raw/bids/2026-12-18/x.jsonl","raw/bids/2026-12-10/../x.jsonl",
                    "raw/bids/2026-12-10/a\\b.jsonl","not-raw/private.jsonl"):
            with self.subTest(bad=bad),self.assertRaises(Stop):exact_member(bad)

    def _bad(self,kind):
        a=self.scope/(kind+".tar.gz")
        paths=[(DB,self.db,self.db.stat().st_size),*payload_paths(self.scope)]
        m=make_manifest(paths,self.guard)
        blob=json.dumps(m).encode()
        with gzip.open(a,"wb") as z, tarfile.open(fileobj=z,mode="w",format=tarfile.USTAR_FORMAT) as out:
            out.addfile(tar_info(MANIFEST,len(blob)),io.BytesIO(blob))
            x=tar_info(DB,self.db.stat().st_size)
            if kind=="link":
                x.type=tarfile.SYMTYPE;x.linkname="/tmp/forbidden";x.size=0
                out.addfile(x)
            elif kind=="extension":
                x.type=tarfile.XHDTYPE;x.size=1024**3
                out.addfile(x)
            else:
                actual=self.db.read_bytes()
                out.addfile(x,io.BytesIO(b"X"+actual[1:]))
        return a

    def test_invalid_metadata_or_checksum_never_restores(self):
        for kind in ("link","extension","hash"):
            with tempfile.TemporaryDirectory(dir=self.scope) as t:
                with self.subTest(kind=kind),self.assertRaises(Stop):
                    extract_checked(self._bad(kind),Path(t),self.guard)

if __name__=="__main__":unittest.main()

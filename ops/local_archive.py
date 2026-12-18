"""Create, verify and optionally keep a sterile restore of an independently sealed local collection."""
import argparse
import contextlib
import gzip
import hashlib
import io
import json
import os
from pathlib import Path,PurePosixPath
import re
import sqlite3
import stat
import sys
import tarfile
import tempfile
from time import perf_counter
from .local_common import (DB,DAYS,END,MAX_TIME,MIN_GUARD,SEAL,SERVICES,START,Stop,deny,disk_guard,
    json_file,lcheck,lowered_priority,no_duplicates,released_paths,sha256,supervised_root,utcstamp,workspace_bytes,writer)
from .local_run import completion,pycmd,run_core

FILE_NAME="g2b-20261018-20261217.tar.gz"
MANIFEST="g2b-archive-manifest.json"
BUF=1024**2
MAX_MANIFEST=16*1024**2

def exact_member(name):
    if name==DB:return name
    if (not isinstance(name,str) or len(name.encode("utf-8"))>360 or "\\" in name or "\x00" in name):
        deny("unexpected archive member name")
    path=PurePosixPath(name)
    if path.is_absolute() or path.as_posix()!=name or any(x in ("","..",".") for x in path.parts):
        deny("archive member is outside the sterile restore root")
    a=path.parts
    if a[0]=="raw":
        if (len(a)!=4 or a[1] not in SERVICES or not re.fullmatch("[0-9]{4}-[0-9]{2}-[0-9]{2}",a[2])
                or not START<=a[2]<=END or not re.fullmatch(r"[A-Za-z0-9_.-]+[.]jsonl",a[3])):
            deny("raw archive member is outside the approved partition range")
    elif a[0]=="recovery":
        if len(a)<2 or any(not re.fullmatch(r"[A-Za-z0-9_.-]+",x) for x in a[1:]):
            deny("unexpected private recovery artifact path")
    else:deny("archive member category not authorized")
    return name

def payload_paths(root):
    files=[]
    dev=root.stat().st_dev
    for sub in ("raw","recovery"):
        base=root/sub
        if sub=="recovery" and not base.exists() and not base.is_symlink():continue
        lcheck(base,"dir")
        for parent,dirs,names in os.walk(base,followlinks=False):
            for s in dirs:
                p=Path(parent)/s
                lcheck(p,"dir")
                if p.stat().st_dev!=dev:deny("archive payload crosses the approved local volume")
            for name in names:
                p=lcheck(Path(parent)/name,"file");st=p.stat()
                if st.st_dev!=dev or st.st_nlink!=1:
                    deny("archive payload contains a foreign or hard-linked record")
                rel=exact_member(p.relative_to(root).as_posix())
                files.append((rel,p,st.st_size))
    if not files or not any(r.startswith("raw/") for r,p,n in files):
        deny("no verified raw partitions to archive")
    return sorted(files)

class Guard:
    def __init__(self,root,minfree,maxbytes,max_seconds):
        self.root=root;self.minfree=minfree;self.maxbytes=maxbytes
        self.start=perf_counter();self.last=0;self.deadline=self.start+max_seconds
    def remain(self):
        return max(0,int(self.deadline-perf_counter()))
    def check(self,prospective=0,force=False):
        now=perf_counter()
        if now>=self.deadline:deny("low-priority local archive reached its reviewed deadline")
        if force or prospective or now-self.last>=0.6:
            r=disk_guard(self.root,self.minfree,self.maxbytes,prospective)
            self.last=now
            return r

def digest_file(path,guard):
    h=hashlib.sha256()
    with path.open("rb") as f:
        while block:=f.read(BUF):
            guard.check();h.update(block)
    return h.hexdigest()

class Reader:
    def __init__(self,path,guard):
        self.fd=path.open("rb");self.guard=guard;self.h=hashlib.sha256()
    def read(self,n):
        self.guard.check()
        b=self.fd.read(n);self.h.update(b);return b
    def __enter__(self):return self
    def __exit__(self,*_):self.fd.close()

class Writer:
    def __init__(self,file,guard):self.file=file;self.guard=guard
    def write(self,raw):
        self.guard.check()
        return self.file.write(raw)
    def flush(self):return self.file.flush()

def backup(source,target,guard):
    lcheck(source,"file")
    if target.exists() or target.is_symlink():deny("snapshot destination not fresh")
    with sqlite3.connect(source.as_uri()+"?mode=ro",uri=True) as src,sqlite3.connect(target) as dst:
        src.backup(dst,pages=128,sleep=.01,progress=lambda *_:guard.check())
        if dst.execute("PRAGMA integrity_check").fetchall()!=[("ok",)] or dst.execute("PRAGMA foreign_key_check").fetchone():
            deny("coherent SQLite snapshot integrity check failed")
        if dst.execute("PRAGMA journal_mode=DELETE").fetchone()[0]!="delete":
            deny("snapshot cannot be made single-file")
    # Connection context commits, and helper scope releases connection handles before copying.
    if any(Path(str(target)+ext).exists() for ext in ("-wal","-shm","-journal")):
        deny("unexpected snapshot sidecar")

def make_manifest(files,guard):
    return {"format":"g2b-local-complete-v1","start":START,"end":END,"days":DAYS,"created_utc":utcstamp(),
            "files":[{"name":n,"size":z,"sha256":digest_file(p,guard)} for n,p,z in files]}

def tar_info(name,size):
    m=tarfile.TarInfo(name);m.size=size;m.mode=0o600;m.uid=m.gid=0;m.mtime=0
    return m

def compress(path,files,manifest,guard):
    body=json.dumps(manifest,sort_keys=True,separators=(",",":")).encode()
    if len(body)>MAX_MANIFEST:deny("private archive manifest exceeds safe size")
    with path.open("xb") as fd:
        with gzip.GzipFile(fileobj=fd,mode="wb",compresslevel=1,mtime=0,filename="") as gzipfile:
            with tarfile.open(fileobj=Writer(gzipfile,guard),mode="w|",format=tarfile.USTAR_FORMAT) as out:
                out.addfile(tar_info(MANIFEST,len(body)),io.BytesIO(body))
                for (name,p,n),entry in zip(files,manifest["files"],strict=True):
                    with Reader(p,guard) as src:
                        out.addfile(tar_info(name,n),src)
                        if src.h.hexdigest()!=entry["sha256"]:
                            deny("payload changed during archive creation")
        fd.flush();os.fsync(fd.fileno())
    guard.check(force=True)

def manifest_entries(m):
    if (not isinstance(m,dict) or set(m)!={"format","start","end","days","created_utc","files"}
            or m["format"]!="g2b-local-complete-v1" or (m["start"],m["end"],m["days"])!=(START,END,DAYS)
            or not isinstance(m["files"],list) or not 2<=len(m["files"])<=30000):
        deny("archive manifest does not match the exact completed collection")
    entries={}
    for q in m["files"]:
        if (not isinstance(q,dict) or set(q)!={"name","size","sha256"} or type(q["size"]) is not int
                or not 0<=q["size"]<=2**61 or not isinstance(q["sha256"],str)
                or not re.fullmatch("[0-9a-f]{64}",q["sha256"])):
            deny("private archive manifest contains invalid size or checksum")
        name=exact_member(q["name"])
        if name.casefold() in entries:deny("archive has duplicate case-insensitive files")
        entries[name.casefold()]=q
    if DB not in entries or not any(i.startswith("raw/") for i in entries):
        deny("archive is missing required SQLite or exact raw partitions")
    return entries

def read_header(stream,guard):
    guard.check()
    buf=stream.read(512)
    if len(buf)!=512:deny("archive tar header truncated")
    if not any(buf):
        if stream.read(512)!=b"\x00"*512:deny("archive end-of-tar boundary invalid")
        tail=stream.read(10241)
        if len(tail)>10240 or any(tail):deny("archive has unexpected content after the exact payload")
        return None
    try: h=tarfile.TarInfo.frombuf(buf,"utf-8","strict")
    except (tarfile.HeaderError,ValueError,UnicodeError):deny("invalid simple tar member metadata")
    # No extension headers, PAX/GNU metadata, links, special files or unbounded
    # metadata decoding before the declared size is checked.
    if h.type not in (tarfile.REGTYPE,tarfile.AREGTYPE):deny("archive uses a non-regular or extended header")
    return h

def read_padding(stream,size):
    n=(-size)%512
    if n and stream.read(n)!=b"\x00"*n:deny("archive block padding is not canonical")

def extract_checked(archive,target,guard):
    lcheck(archive,"file"); lcheck(target,"dir")
    if any(target.iterdir()):deny("restore must begin in an empty sterile directory")
    seen=set();total=0
    with gzip.open(archive,"rb") as stream:
        first=read_header(stream,guard)
        if first is None or first.name!=MANIFEST or not 1<=first.size<=MAX_MANIFEST:
            deny("archive does not start with its bounded local integrity manifest")
        raw=stream.read(first.size)
        if len(raw)!=first.size:deny("archive integrity manifest truncated")
        read_padding(stream,first.size)
        m=json.loads(raw,object_pairs_hook=no_duplicates)
        entries=manifest_entries(m)
        guard.check(sum(n["size"] for n in entries.values()),force=True)
        while member:=read_header(stream,guard):
            name=exact_member(member.name);ident=name.casefold()
            item=entries.get(ident)
            if not item or ident in seen or item["name"]!=name or item["size"]!=member.size:
                deny("archive member failed exact manifest type/size/path check")
            seen.add(ident)
            dst=target/name
            dst.parent.mkdir(parents=True,exist_ok=True)
            lcheck(dst.parent,"dir")
            h=hashlib.sha256();left=member.size
            with dst.open("xb") as out:
                while left:
                    guard.check()
                    data=stream.read(min(BUF,left))
                    if not data:deny("archive ended before the declared raw or SQLite bytes")
                    out.write(data);h.update(data);left-=len(data)
                out.flush();os.fsync(out.fileno())
            read_padding(stream,member.size)
            if h.hexdigest()!=item["sha256"]:
                deny("archive restore does not match its private checksum manifest")
            total+=member.size
    if seen!=set(entries):deny("archive is missing one or more declared exact payload files")
    guard.check(force=True)
    return m,total

def check_db(root,project,upstream,guard,lock):
    if any((root/(DB+ext)).exists() for ext in ("-wal","-shm","-journal")):
        deny("retained curated SQLite is not a single cleanly closed file")
    left=guard.remain()
    if left<5:deny("insufficient independent restore verification time")
    p={"max_seconds":left,"min_free_bytes":guard.minfree,"max_workspace_bytes":guard.maxbytes}
    # Monitor the actual owner's shared workspace, not only the temporary extracted subtree.
    status,value=run_core(pycmd(project,upstream,["verify","--root",str(root),"--start",START,"--end",END]),
                          project,guard.root,p,lock)
    if status!=0 or not completion(value,DAYS):
        deny("independent exact-range raw and SQLite restore verification did not pass")

def authorize_seal(root,expected):
    path=lcheck(root/"state"/SEAL,"file")
    if not re.fullmatch("[a-f0-9]{64}",expected):deny("independently approved full-range digest required")
    s=json_file(path,expected_sha=expected)
    if s.get("start")!=START or s.get("end")!=END or not completion(s.get("proof",{}),DAYS):
        deny("archive forbidden until the exact 61×26 source windows and conditional process complete")
    return s

def main():
    p=argparse.ArgumentParser()
    p.add_argument("mode",choices=["create","verify-restore","restore"])
    p.add_argument("--release-sha",required=True);p.add_argument("--range-seal-sha256",required=True)
    p.add_argument("--min-free-bytes",type=int,required=True);p.add_argument("--max-workspace-bytes",type=int,required=True)
    p.add_argument("--max-seconds",type=int,required=True)
    a=p.parse_args()
    if (not MIN_GUARD<=a.min_free_bytes<=2**61 or not 1<=a.max_workspace_bytes<=2**61
            or not 30<=a.max_seconds<=MAX_TIME or os.getenv("DATA_GO_KR_API_KEY")):
        deny("archive requires reviewed resource boundaries and cannot accept source credentials")
    os.umask(0o077)
    root=supervised_root(); priority=lowered_priority()
    project,upstream=released_paths(a.release_sha)
    target_dir=lcheck(root/"archive","dir")
    final=target_dir/FILE_NAME
    with writer(root) as (state,lock):
        authorize_seal(root,a.range_seal_sha256)
        guard=Guard(root,a.min_free_bytes,a.max_workspace_bytes,a.max_seconds)
        guard.check(force=True)
        with tempfile.TemporaryDirectory(prefix=".archive-work-",dir=target_dir) as tmp:
            work=Path(tmp);sterile=work/"restore";sterile.mkdir()
            if a.mode=="create":
                if final.exists() or final.is_symlink():deny("this completed collection is already archived; do not recompress")
                check_db(root,project,upstream,guard,lock)
                payload=payload_paths(root); db_size=lcheck(root/DB,"file").stat().st_size
                projected=db_size+sum(n for _,_,n in payload)
                # Reserve snapshot, worst-case compressed tar and a real sterile restore at once.
                guard.check(db_size+2*projected+projected//20+4096*(len(payload)+32),force=True)
                source_snapshot=work/"snapshot.sqlite"
                backup(root/DB,source_snapshot,guard)
                files=[(DB,source_snapshot,source_snapshot.stat().st_size),*payload]
                manifest=make_manifest(files,guard)
                candidate=work/"pending.tar.gz"
                compress(candidate,files,manifest,guard)
                fresh,total=extract_checked(candidate,sterile,guard)
                if fresh!=manifest:deny("sterile restore manifest differs from completed local snapshot")
                check_db(sterile,project,upstream,guard,lock)
                guard.check(force=True)
                # Same-volume creation without replacing any destination.
                os.link(candidate,final,follow_symlinks=False)
                candidate.unlink()
                guard.check(force=True)
                print(json.dumps({"archive":"verified_new","raw_and_db_bytes":total,"archive_bytes":final.stat().st_size,
                     "member_count":len(manifest["files"]),"wsl_nice":priority,"originals_deleted":False,
                     "restored_db_and_raw_verified":True},sort_keys=True),flush=True)
            else:
                manifest,total=extract_checked(final,sterile,guard)
                check_db(sterile,project,upstream,guard,lock)
                if a.mode=="restore":
                    dest=target_dir/"restore-verified"
                    if dest.exists() or dest.is_symlink():deny("restore destination is already occupied")
                    # Guarded by the Windows native + WSL lock and same authorized ACL tree.
                    sterile.rename(dest)
                print(json.dumps({"archive":"verified_restore","restored_bytes":total,"member_count":len(manifest["files"]),
                     "wsl_nice":priority,"restore_kept":a.mode=="restore","originals_deleted":False},sort_keys=True),flush=True)

if __name__=="__main__":
    try:main()
    except Stop as e:sys.exit("Local archive stopped: "+str(e))
    except Exception as e:sys.exit("Local archive stopped: "+type(e).__name__)

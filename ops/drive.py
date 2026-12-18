"""Binary-only Drive v3 transport for two explicitly provisioned, owner-only files.
No token, IDs, URLs, raw responses or DB content may be printed. Standard library only.
"""
import hashlib
import hmac
import json
import os
import re
import sqlite3
import tempfile
from pathlib import Path
from time import perf_counter
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, HTTPRedirectHandler, build_opener

API = "https://www.googleapis.com/drive/v3/files"
UPLOAD = "https://www.googleapis.com/upload/drive/v3/files"
TOKEN = "https://oauth2.googleapis.com/token"
SCOPE = "https://www.googleapis.com/auth/drive.file"
AUTHORIZED_PARENT_SHA256 = "cb04d5e01388aeda639165d521422ac5e1a7bb10147f2397aea96f85d6a25f99"
FULL_SCOPE = "https://www.googleapis.com/auth/drive"
FOLDER_FIELDS = "id,mimeType,trashed,ownedByMe,driveId,shared,permissions(type,role),capabilities(canAddChildren)"
CHUNK = 8 * 1024 * 1024
FIELDS = "id,name,parents,trashed,ownedByMe,driveId,headRevisionId,md5Checksum,size,appProperties,permissions(type,role),capabilities(canEdit)"
REV = "id,md5Checksum,size,keepForever"
TAG = "comus93-g2b-v1"

class Problem(Exception):
    """Only constant, non-sensitive messages."""
class Remote(Problem):
    def __init__(self, status):
        self.status = status
        super().__init__("Drive/OAuth HTTP %d" % status)
class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

def opaque(value):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,200}", value or ""):
        raise Problem("invalid or missing configured identifier")
    return value

def dig(path,alg="md5"):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, alg).hexdigest()

def sqlite_ok(path):
    path = Path(path)
    if not path.is_file() or path.stat().st_size < 512:
        raise Problem("missing or empty SQLite candidate")
    if any(Path(str(path)+s).exists() for s in ("-wal","-shm","-journal")):
        raise Problem("SQLite sidecars found; checkpoint and close first")
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro&immutable=1", uri=True) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise Problem("SQLite integrity_check failed")
        if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise Problem("SQLite foreign_key_check failed")

def new_db(path):
    with sqlite3.connect(path) as con:
        con.execute("VACUUM")
    sqlite_ok(path)

class Drive:
    def __init__(self, token, fileid, parent, role):
        self.token, self.id, self.parent = token, opaque(fileid), opaque(parent)
        if role not in ("live","canary"): raise Problem("unsupported file role")
        self.role = role
        self.name = "g2b.db" if role == "live" else "g2b-canary.sqlite"
        self.base = API+"/"+self.id
        self.net = build_opener(NoRedirect())
        self.transfer_metrics = None

    @classmethod
    def from_env(cls, role):
        target=cls.configured_pair()[role]
        target.check_folder()
        return target

    @classmethod
    def configured_pair(cls, expected_parent_sha256=AUTHORIZED_PARENT_SHA256):
        live,canary=opaque(os.getenv("G2B_DRIVE_FILE_ID")),opaque(os.getenv("G2B_DRIVE_CANARY_ID"))
        folder=opaque(os.getenv("G2B_DRIVE_FOLDER_ID"))
        if len({live,canary,folder})!=3: raise Problem("production, canary and folder identifiers must differ")
        if expected_parent_sha256 is not None and not hmac.compare_digest(
                hashlib.sha256(folder.encode("ascii")).hexdigest(),expected_parent_sha256):
            raise Problem("configured parent is not the exact owner-authorized UAT folder")
        try:
            v=json.loads(os.environ["G2B_DRIVE_OAUTH"])
            data=urlencode({k:v[k] for k in ("client_id","client_secret","refresh_token")} |
                           {"grant_type":"refresh_token"}).encode()
        except (KeyError, ValueError, TypeError):
            raise Problem("configure G2B_DRIVE_OAUTH in private Actions secrets") from None
        try:
            with build_opener(NoRedirect()).open(Request(TOKEN,data=data),timeout=45) as r:
                auth=json.load(r)
        except HTTPError as ex:
            try:
                code=json.loads(ex.read(8192)).get("error")
            except (ValueError, TypeError, AttributeError, OSError):
                code=None
            if code in ("invalid_grant","invalid_client","unauthorized_client"):
                raise Problem("OAuth refresh rejected: "+code) from None
            raise Remote(ex.code) from None
        except (URLError, OSError, ValueError): raise Problem("OAuth refresh unavailable") from None
        if set(auth.get("scope","").split()) not in ({SCOPE},{FULL_SCOPE}) or not auth.get("access_token"):
            raise Problem("OAuth grant must explicitly be only drive.file or drive")
        return {r:cls(auth["access_token"],i,folder,r) for r,i in (("live",live),("canary",canary))}

    def request(self, method, url, *, data=None, params=None, headers=None, stream=None):
        hdr={"Authorization":"Bearer "+self.token, **(headers or {})}
        if isinstance(data,dict):
            data=json.dumps(data,separators=(",",":")).encode(); hdr["Content-Type"]="application/json"
        if params: url += ("&" if "?" in url else "?")+urlencode(params)
        req=Request(url,method=method,headers=hdr,data=data)
        try:
            result=self.net.open(req, timeout=120)
        except HTTPError as ex:
            if ex.code==308 and method=="PUT" and ex.headers.get("Range"):
                return 308, ex.headers, {}
            raise Remote(ex.code) from None
        except (URLError, TimeoutError, OSError): raise Problem("transport outcome uncertain; recheck head") from None
        with result as r:
            if stream is not None:
                with open(stream,"wb") as out:
                    while block:=r.read(1024*1024): out.write(block)
                return r.status,r.headers,{}
            s=r.read(1024*1024+1)
            if len(s)>1024*1024: raise Problem("oversized metadata response")
            return r.status,r.headers,(json.loads(s) if s else {})

    def meta(self):
        return self.request("GET",self.base,params={"fields":FIELDS})[2]

    def check_folder(self):
        # No list/search; only the owner-authorized exact folder ID.
        folder=self.request("GET",API+"/"+self.parent,params={"fields":FOLDER_FIELDS})[2]
        if not (folder.get("id")==self.parent and folder.get("mimeType")=="application/vnd.google-apps.folder"
                and folder.get("trashed") is False and folder.get("ownedByMe") is True
                and folder.get("shared") is False and not folder.get("driveId")
                and folder.get("capabilities",{}).get("canAddChildren") is True
                and folder.get("permissions")==[{"role":"owner","type":"user"}]):
            raise Problem("configured destination is not a private writable owner-only My Drive folder")

    def check(self, m):
        p=m.get("appProperties",{})
        permissions=m.get("permissions",[])
        if not (m.get("id")==self.id and m.get("name")==self.name
                and not m.get("trashed") and not m.get("driveId") and m.get("ownedByMe")
                and m.get("capabilities",{}).get("canEdit") and permissions
                and all(x.get("role")=="owner" and x.get("type")=="user" for x in permissions)
                and p.get("collector")==TAG and p.get("role")==self.role
                and m.get("parents")==[self.parent]):
            raise Problem("wrong file, folder, ownership, permissions or app marker")

    def rev(self, rid):
        return self.request("GET",self.base+"/revisions/"+opaque(rid),params={"fields":REV})[2]

    def download(self, path, m, rid=None):
        started=perf_counter()
        self.check(m)
        which=self.rev(rid) if rid else m
        if rid and not which.get("keepForever"): raise Problem("only pinned rollback revisions accepted")
        self.request("GET",self.base+("/revisions/"+opaque(rid) if rid else ""),
                     params={"alt":"media"},stream=path)
        if dig(path)!=which.get("md5Checksum") or os.path.getsize(path)!=int(which.get("size",-1)):
            raise Problem("download checksum/size mismatch")
        sqlite_ok(path)
        self.measure_transfer("download",path,started)

    def measure_transfer(self,name,path,started):
        if self.transfer_metrics is not None:
            self.transfer_metrics.append({"kind":name,"bytes":os.path.getsize(path),"elapsed_ms":round((perf_counter()-started)*1000)})

    def upload(self,path,*,create=False):
        started=perf_counter()
        total=os.path.getsize(path)
        meta=({"id":self.id,"name":self.name,"mimeType":"application/x-sqlite3",
               "parents":[self.parent],"appProperties":{"collector":TAG,"role":self.role}} if create else {})
        _,headers,_=self.request("POST" if create else "PATCH",UPLOAD+("" if create else "/"+self.id),
                params={"uploadType":"resumable","fields":FIELDS},data=meta,
                headers={"X-Upload-Content-Type":"application/x-sqlite3","X-Upload-Content-Length":str(total)})
        loc=headers.get("Location",""); u=urlsplit(loc)
        if u.scheme!="https" or u.hostname!="www.googleapis.com" or u.port not in (None,443) or u.username or not u.path.startswith("/upload/drive/v3/files") or u.fragment:
            raise Problem("unexpected resumable upload destination")
        with open(path,"rb") as f:
            for start in range(0,total,CHUNK):
                chunk=f.read(CHUNK); end=start+len(chunk)-1
                st,h,_=self.request("PUT",loc,data=chunk,headers={"Content-Range":f"bytes {start}-{end}/{total}",
                                                         "Content-Type":"application/x-sqlite3"})
                if end<total-1 and not (st==308 and h.get("Range")==f"bytes=0-{end}"):
                    raise Problem("unexpected incomplete chunk acknowledgment")
                if end==total-1 and st not in (200,201):
                    raise Problem("upload is not committed")
        self.measure_transfer("upload",path,started)

    def bootstrap_target(self,path):
        # An existing file is admissible only as an exact, read-only pristine target.
        try: m=self.meta()
        except Remote as ex:
            if ex.status!=404: raise
            return None
        self.check(m)
        if m.get("md5Checksum")!=dig(path) or int(m.get("size",-1))!=os.path.getsize(path):
            raise Problem("existing target is not the expected empty bootstrap snapshot")
        return m

    def initialize(self,path):
        # Both reserved ID and parent are exact; no name search and no update path for existing files.
        self.check_folder()
        m=self.bootstrap_target(path)
        if m is not None:
            self.assert_same_snapshot(path,m)
            return m, False
        self.upload(path,create=True)
        m=self.meta(); self.check(m)
        self.assert_same_snapshot(path,m)
        return m, True

    def assert_same_snapshot(self,path,m):
        with tempfile.TemporaryDirectory() as tmp:
            remote=Path(tmp)/"verify.db"
            self.download(remote,m)
            if os.path.getsize(remote)!=os.path.getsize(path) or dig(remote,"sha256")!=dig(path,"sha256"):
                raise Problem("Drive snapshot bytes differ from expected SQLite")
        self.require_head(m)

    def require_head(self, original):
        current=self.meta(); self.check(current)
        if any(current.get(k)!=original.get(k) for k in ("id","headRevisionId","md5Checksum","size")):
            raise Problem("head changed; refusing concurrent overwrite")
        return current

    def pin(self,rid,checksum):
        r=self.rev(rid)
        if r.get("md5Checksum")!=checksum: raise Problem("prior revision checksum mismatch")
        already=bool(r.get("keepForever"))
        if not already:
            self.request("PATCH",self.base+"/revisions/"+opaque(rid),data={"keepForever":True})
        v=self.rev(rid)
        if not v.get("keepForever") or v.get("md5Checksum")!=checksum:
            raise Problem("unable to secure previous known-good revision")
        return not already

    def props(self, values):
        self.request("PATCH",self.base,data={"appProperties":values})
        check=self.meta(); self.check(check)
        if any(check.get("appProperties",{}).get(k,"")!=v for k,v in values.items()):
            raise Problem("private revision journal was not saved")
    def rotate(self,m,owned):
        # Only revisions marked by our own prior successful operation. Never delete arbitrary pins.
        props=m.get("appProperties",{}); old=[opaque(props[k]) for k in ("pinOlder","pinNewer") if props.get(k)]
        ledger=list(dict.fromkeys(old+([owned] if owned else [])))
        while len(ledger)>2:
            drop=ledger[0]
            if drop in (m.get("headRevisionId"),owned): raise Problem("unsafe revision retention")
            self.require_head(m)
            try: self.request("DELETE",self.base+"/revisions/"+drop)
            except Remote as ex:
                if ex.status!=404: raise
            ledger.pop(0)
        self.require_head(m)
        self.props({"pinOlder":ledger[-2] if len(ledger)>1 else "", "pinNewer":ledger[-1] if ledger else "",
                    "pendingGood":"","pendingMD5":"","pendingOwned":""})

    def postcheck(self,path,prior):
        now=self.meta(); self.check(now)
        if now.get("md5Checksum")!=dig(path) or int(now.get("size",-1))!=os.path.getsize(path) or now.get("headRevisionId")==prior:
            raise Problem("unexpected new head; prior recovery journal kept")
        with tempfile.TemporaryDirectory() as tmp:
            remote=Path(tmp)/"audit.db"; self.download(remote,now)
            if dig(remote,"sha256")!=dig(path,"sha256"):
                raise Problem("redownloaded content differs from verified local SQLite")
        return self.require_head(now)

    def send_once(self,path,original):
        self.require_head(original)
        try: self.upload(path)
        except (Problem,OSError) as ex:
            # Lost acknowledgement: adopt exactly the independently redownloaded candidate only.
            try: return self.postcheck(path,original["headRevisionId"])
            except (Problem,OSError): raise ex
        return self.postcheck(path,original["headRevisionId"])

    def publish(self,path,original):
        sqlite_ok(path); original=self.require_head(original)
        if original.get("appProperties",{}).get("pendingGood"):
            raise Problem("unresolved prior publication; explicit recovery required")
        if dig(path)==original.get("md5Checksum"):
            with tempfile.TemporaryDirectory() as tmp:
                copy=Path(tmp)/"equal.db";self.download(copy,original)
                if dig(copy,"sha256")!=dig(path,"sha256"): raise Problem("same MD5 but distinct candidate")
            return original
        prior=opaque(original.get("headRevisionId"))
        checksum=original["md5Checksum"]
        rev=self.rev(prior)
        if rev.get("md5Checksum")!=checksum: raise Problem("head/revision disagreement")
        ours=not rev.get("keepForever")
        # Save prior ID and digest BEFORE pinning/upload. Ambiguous acknowledgements cannot strand
        # the only known-good recovery target. No automatic overwrite of an unexpected head.
        self.props({"pendingGood":prior,"pendingMD5":checksum,"pendingOwned":"1" if ours else "0"})
        self.require_head(original)
        self.pin(prior,checksum)
        now=self.send_once(path,original)
        self.rotate(now,prior if ours else None)
        return self.require_head(now)

    def restore(self,path,current,expected):
        current=self.require_head(current)
        if not expected or current.get("headRevisionId")!=expected:
            raise Problem("restore requires operator-confirmed exact current head revision")
        p=current.get("appProperties",{})
        rid=opaque(p.get("pendingGood") or p.get("pinNewer"))
        r=self.rev(rid)
        if p.get("pendingGood") and r.get("md5Checksum")!=p.get("pendingMD5"):
            raise Problem("journal checksum no longer matches revision")
        if not r.get("keepForever"):
            if rid!=expected or not p.get("pendingGood"): raise Problem("recovery target is not pinned")
            self.pin(rid,p["pendingMD5"])
        self.download(path,current,rid=rid)
        if not p.get("pendingGood"):
            self.props({"pendingGood":rid,"pendingMD5":r["md5Checksum"],"pendingOwned":"0"})
        self.require_head(current)
        if rid==expected:
            with tempfile.TemporaryDirectory() as tmp:
                cp=Path(tmp)/"current.db";self.download(cp,current)
                if dig(cp,"sha256")!=dig(path,"sha256"): raise Problem("unchanged head failed verification")
            out=current
        else:
            # Crucially, current body can be corrupt. Do not pin it as good or run integrity on it.
            out=self.send_once(path,current)
        self.rotate(out,rid if p.get("pendingOwned")=="1" else None)
        return self.require_head(out)

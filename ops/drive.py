"""Binary-only Drive v3 transport for two explicitly provisioned, owner-only files.
No token, IDs, URLs, raw responses or DB content may be printed. Standard library only.
"""
import hashlib
import json
import os
import re
import sqlite3
import tempfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, HTTPRedirectHandler, build_opener

API = "https://www.googleapis.com/drive/v3/files"
UPLOAD = "https://www.googleapis.com/upload/drive/v3/files"
TOKEN = "https://oauth2.googleapis.com/token"
SCOPE = "https://www.googleapis.com/auth/drive.file"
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

def dig(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "md5").hexdigest()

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

    @classmethod
    def from_env(cls, role):
        try:
            v=json.loads(os.environ["G2B_DRIVE_OAUTH"])
            data=urlencode({k:v[k] for k in ("client_id","client_secret","refresh_token")} |
                           {"grant_type":"refresh_token"}).encode()
        except (KeyError, ValueError, TypeError):
            raise Problem("configure G2B_DRIVE_OAUTH in private Actions secrets") from None
        try:
            with build_opener(NoRedirect()).open(Request(TOKEN,data=data),timeout=45) as r:
                auth=json.load(r)
        except HTTPError as ex: raise Remote(ex.code) from None
        except (URLError, OSError, ValueError): raise Problem("OAuth refresh unavailable") from None
        if set(auth.get("scope","").split()) != {SCOPE} or not auth.get("access_token"):
            raise Problem("OAuth must grant only drive.file; check consent/scopes")
        live,canary=opaque(os.getenv("G2B_DRIVE_FILE_ID")),opaque(os.getenv("G2B_DRIVE_CANARY_ID"))
        if live==canary: raise Problem("canary and production IDs must differ")
        return cls(auth["access_token"], live if role=="live" else canary,
                   os.getenv("G2B_DRIVE_FOLDER_ID"), role)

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

    def check(self, m, *, root_ok=False):
        p=m.get("appProperties",{})
        permissions=m.get("permissions",[])
        if not (m.get("id")==self.id and m.get("name")==self.name
                and not m.get("trashed") and not m.get("driveId") and m.get("ownedByMe")
                and m.get("capabilities",{}).get("canEdit") and permissions
                and all(x.get("role")=="owner" and x.get("type")=="user" for x in permissions)
                and p.get("collector")==TAG and p.get("role")==self.role
                and (root_ok or m.get("parents")==[self.parent])):
            raise Problem("wrong file, folder, ownership, permissions or app marker")

    def rev(self, rid):
        return self.request("GET",self.base+"/revisions/"+opaque(rid),params={"fields":REV})[2]

    def download(self, path, m, rid=None):
        self.check(m)
        which=self.rev(rid) if rid else m
        if rid and not which.get("keepForever"): raise Problem("only pinned rollback revisions accepted")
        self.request("GET",self.base+("/revisions/"+opaque(rid) if rid else ""),
                     params={"alt":"media"},stream=path)
        if dig(path)!=which.get("md5Checksum") or os.path.getsize(path)!=int(which.get("size",-1)):
            raise Problem("download checksum/size mismatch")
        sqlite_ok(path)

    def upload(self,path,*,create=False):
        total=os.path.getsize(path)
        meta=({"id":self.id,"name":self.name,"mimeType":"application/x-sqlite3",
               "appProperties":{"collector":TAG,"role":self.role}} if create else {})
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

    def initialize(self,path):
        # Only explicit bootstrap for user-preallocated ID. Never select by name, overwrite, or fallback.
        try: m=self.meta()
        except Remote as ex:
            if ex.status!=404: raise
            self.upload(path,create=True)
            m=self.meta()
        self.check(m,root_ok=True)
        if m.get("md5Checksum")!=dig(path): raise Problem("bootstrap target is not our empty database")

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

    def rotate(self,m,owned):
        # Only revisions marked by our own prior successful operation. Never delete arbitrary pins.
        props=m.get("appProperties",{}); old=[opaque(x) for x in props.get("managedPins","").split(",") if x]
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
        self.request("PATCH",self.base,data={"appProperties":{"managedPins":",".join(ledger)}})

    def publish(self,path,original):
        sqlite_ok(path); self.require_head(original)
        expected=dig(path)
        if expected==original.get("md5Checksum"): return original
        prior=opaque(original.get("headRevisionId"))
        ours=self.pin(prior,original.get("md5Checksum"))
        self.require_head(original)
        # A lost final response is not a license for a second write. Inspect the authoritative head.
        try: self.upload(path)
        except (Problem,OSError) as err:
            now=self.meta(); self.check(now)
            if now.get("md5Checksum")!=expected or now.get("headRevisionId")==prior: raise err
        now=self.meta(); self.check(now)
        if now.get("md5Checksum")!=expected or int(now.get("size",-1))!=os.path.getsize(path) or now.get("headRevisionId")==prior:
            raise Problem("unexpected new head; old revision pinned; do not overwrite blindly")
        with tempfile.TemporaryDirectory() as tmp:
            self.download(Path(tmp)/"verify.db",now)
        self.rotate(now,prior if ours else None)
        return self.require_head(now)

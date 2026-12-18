"""Local-only safety boundary. Native Windows ACL/reparse proof is an external prerequisite."""
import contextlib
from datetime import date,datetime,timedelta,timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import tempfile

ROOT=Path("/mnt/d/Workspace/db/g2b-data")
RELEASE_BASE=Path("/mnt/c/Users/comus/AppData/Local/g2b-data/local-two-month-private/releases")
START="2026-10-18"
END="2026-12-17"
DAY="2026-12-10"
DAYS=61
SERVICES=("bids","awards","contracts","standard","process")
KST=timezone(timedelta(hours=9))
DB="g2b.sqlite"
SEAL="range-verified.json"
DAY_SEAL="day-verified.json"
PILOT_SEAL="pilot-verified.json"
OLD_DATE="2026-12-18"
KNOWN_OLD={"bids":20,"awards":15,"contracts":45,"standard":34,"process":3}
MIN_GUARD=200*1024**3
MAX_TIME=3600
SAFE_STATUS={"complete","checkpoint","source_blocked","operator_backpressure","run_budget_exhausted",
 "daily_budget_exhausted","transport_circuit_open","run_time_limit","workspace_byte_limit",
 "disk_free_limit","integrity_ok","full_range_verified","max_reached","run_growth_limit",
 "page_limit","volatile_page_reset","nonprogress","invalid_config","invalid_config_or_upstream_missing",
 "http_401","http_403","http_429","api_error_20","api_error_21","api_error_22","api_error_23",
 "api_error_29","api_error_30","api_error_31","api_error_32","connection_reset","network_timeout",
 "tls_validation_failed","malformed_api_response","source_total_drift","overlapping_source_pages"}

class Stop(Exception):
    """Messages must never contain credential values, API rows, and dynamic paths."""
def deny(message):raise Stop(message)
def safe_status(v):
    return v if isinstance(v,str) and v in SAFE_STATUS else "unclassified"
def sha256(path):
    with path.open("rb") as h:
        return hashlib.file_digest(h,"sha256").hexdigest()

def lcheck(path,kind=None):
    """Validate existing objects and every ancestor. Native NTFS ACL checks happen separately."""
    path=Path(path)
    if not path.is_absolute() or ".." in path.parts:
        deny("path must be normalized and absolute")
    for p in [*reversed(path.parents),path]:
        try: m=p.lstat().st_mode
        except FileNotFoundError:deny("approved path or one parent is missing")
        if stat.S_ISLNK(m):deny("any symlink or substituted ancestor is forbidden")
        if p!=path and not stat.S_ISDIR(m):deny("approved parent is not a directory")
    if ((kind=="file" and not stat.S_ISREG(m)) or (kind=="dir" and not stat.S_ISDIR(m))):
        deny("configured object has wrong type")
    if kind=="file" and path.lstat().st_nlink!=1:deny("hard-linked sensitive file is not permitted")
    if path.resolve(strict=True)!=path:deny("approved path resolves outside its fixed location")
    return path

def supervised_root():
    # Marker is an attestation from the reviewed Windows supervisor, NOT a way
    # to derive NTFS ACL correctness from Linux chmod or a security credential.
    if (os.name!="posix" or not hasattr(os,"geteuid") or os.geteuid()==0
            or not sys.flags.isolated or not sys.flags.no_site or not sys.flags.dont_write_bytecode
            or "microsoft" not in os.uname().release.lower()
            or os.getenv("G2B_NATIVE_ACL_AND_LOCK")!="verified"):
        deny("requires approved native Windows ACL/lock supervisor and WSL -I -S -B")
    return lcheck(ROOT,"dir")

def released_paths(release):
    if not isinstance(release,str) or not re.fullmatch(r"[0-9a-f]{40}",release):
        deny("exact independently reviewed source SHA is required")
    # Supervisor separately authenticates both path trees against exact Git
    # manifests before creating this WSL worker. No arbitrary PYTHONPATH.
    r=RELEASE_BASE/release
    return lcheck(r/"project","dir"),lcheck(r/"upstream"/"src","dir")

def no_duplicates(pairs):
    out={}
    for k,v in pairs:
        if k in out:deny("duplicate field in approved local receipt")
        out[k]=v
    return out
def json_file(path,size=65536,expected_sha=None):
    lcheck(path,"file")
    fd=os.open(path,os.O_RDONLY|getattr(os,"O_NOFOLLOW",0))
    with os.fdopen(fd,"rb") as f:
        info=os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:deny("approved receipt object changed before reading")
        buf=f.read(size+1)
    if len(buf)>size:deny("approved local receipt exceeds size limit")
    # Parse precisely the bytes which were independently approved, not an
    # identically named file reopened after the hash check.
    if expected_sha is not None and hashlib.sha256(buf).hexdigest()!=expected_sha:
        deny("independent local receipt digest mismatch")
    try: return json.loads(buf,object_pairs_hook=no_duplicates)
    except (ValueError,UnicodeError):deny("invalid approved local receipt JSON")
def atomic_json(path,data):
    lcheck(path.parent,"dir")
    if path.exists() or path.is_symlink():
        deny("sealed local receipt already exists; refusing replacement")
    fd,temp=tempfile.mkstemp(prefix=".receipt-",dir=path.parent)
    try:
        with os.fdopen(fd,"w",encoding="utf-8",newline="\n") as f:
            json.dump(data,f,sort_keys=True,separators=(",",":")); f.write("\n");f.flush();os.fsync(f.fileno())
        # Same-volume link is exclusive and publishes fully fsynced bytes
        # without replacing an unrelated path. The temporary alias is removed.
        os.link(temp,path,follow_symlinks=False)
        os.unlink(temp)
        with contextlib.suppress(OSError):
            d=os.open(path.parent,os.O_RDONLY|getattr(os,"O_DIRECTORY",0))
            try: os.fsync(d)
            finally: os.close(d)
    finally:
        with contextlib.suppress(FileNotFoundError):os.unlink(temp)

def workspace_bytes(root):
    total=0
    dev=root.stat().st_dev
    for parent,dirs,files in os.walk(root,topdown=True,followlinks=False):
        for label in dirs+files:
            p=Path(parent)/label
            try: s=p.lstat()
            except FileNotFoundError:continue  # journal can disappear during valid locked core progress
            if (s.st_dev!=dev or stat.S_ISLNK(s.st_mode)
                    or (not stat.S_ISREG(s.st_mode) and not stat.S_ISDIR(s.st_mode))):
                deny("foreign mount, junction, symlink, or special file in private workspace")
            if stat.S_ISREG(s.st_mode):
                if s.st_nlink!=1:deny("unexpected hard link in private workspace")
                # Conservative logical count, even for sparse or compressed files.
                total+=s.st_size
    return total

def disk_guard(root,min_free,max_workspace,prospective=0):
    have=shutil.disk_usage(root).free
    used=workspace_bytes(root)
    if have<min_free+prospective:deny("shared D volume below approved safety headroom")
    if used+prospective>max_workspace:deny("private workspace would exceed approved byte cap")
    return {"shared_free":have,"workspace_bytes":used}

def utcstamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

@contextlib.contextmanager
def writer(root):
    """Supplemental WSL flock. Windows native exclusive lock remains required."""
    import fcntl
    state=lcheck(root/"state","dir")
    lock=state/"wsl-writer.lock"
    flags=os.O_CREAT|os.O_RDWR|getattr(os,"O_NOFOLLOW",0)
    fd=os.open(lock,flags,0o600)
    try:
        st=os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1:deny("writer lock is not the expected regular file")
        try: fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:deny("another local g2b writer already holds the lock")
        yield state,fd
    finally:
        os.close(fd)

def quota_vector(caps,debits,kst_day):
    if (type(caps) is not dict or type(debits) is not dict or set(caps)!=set(SERVICES) or set(debits)!=set(SERVICES)):
        deny("approved per-service quota and prior-use evidence must cover five services")
    for k in SERVICES:
        portal_ceiling=10000 if k=="standard" else 1000
        if (type(caps[k]) is not int or type(debits[k]) is not int or not 0<=debits[k]<=caps[k]<=portal_ceiling
                or (kst_day==OLD_DATE and debits[k]<KNOWN_OLD[k])):
            deny("unverified local quota cap or missing already observed provider admissions")
    extra={k:caps[k]-debits[k] for k in SERVICES}
    if not any(extra.values()):deny("no independently approved provider headroom")
    return extra

def lowered_priority():
    current=os.nice(0)
    if current<10: os.nice(10-current)
    current=os.nice(0)
    if current<10:deny("cannot lower local worker scheduling priority")
    return current

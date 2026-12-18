"""Use pinned SIONLAB Client for HTTPS, pacing, validation and safe error decoding.
Project the *official* aggregate contract fields before upstream drops them. Private
JSON is a contact-minimized source representation, not a byte-exact archive.
"""
import re
import json
import hashlib
from .streams import BUSINESS

class SourceError(Exception):
    """Only constant, non-sensitive codes may be passed to the CLI."""
    def __init__(self, code):
        self.code = code if re.fullmatch(r"[a-z][a-z_0-9]{0,78}", str(code)) else "source_error"
        super().__init__(self.code)

def val(row, *names):
    for name in names:
        if row.get(name) is not None and str(row[name]).strip():
            return str(row[name]).strip()
    return ""

def bizno(text):
    s = str(text or "").strip()
    if re.fullmatch(r"[0-9]{3}-[0-9]{2}-[0-9]{5}|[0-9]{10}", s):
        return s.replace("-", "")
    return ""

def packed(value):
    if value in (None, "", []):
        return []
    if isinstance(value, list):
        if not all(isinstance(x, dict) for x in value):
            raise SourceError("unsupported_composite_shape")
        return value
    if isinstance(value, dict):
        if "item" in value:
            return packed(value["item"])
        return [value]
    if not isinstance(value, str):
        raise SourceError("unsupported_composite_shape")
    # Bracketed caret-separated records; do not tokenize an unknown layout or
    # forward an unrecognized string to a public log or normalized name field.
    parts = re.findall(r"\[([^\[\]]*)\]", value)
    rest = re.sub(r"\[[^\[\]]*\]", "", value)
    if not parts or not re.fullmatch(r"[\s,;|]*", rest):
        raise SourceError("unsupported_composite_layout")
    return [[x.strip() for x in part.split("^")] for part in parts]

def parties(raw):
    out = []
    for p in packed(raw):
        candidate = ""
        if isinstance(p, dict):
            name = val(p, "corpNm", "companyNm", "rprsntCorpNm")
            number = bizno(val(p, "corpBizrno", "bizno", "bizrno", "rprsntCorpBizrno", "bizRegNo"))
            role = val(p, "corpDivNm", "cntrctCorpDivNm")
        else:
            if len(p) < 4 or not p[0].isdigit():
                raise SourceError("unknown_corp_layout")
            role, name = p[1], p[3]
            # Current packed format's tail may contain a registration number,
            # but the publisher's rendered docs do not establish the index.
            # A shaped value is only a candidate, never a proven supplier ID.
            number = ""
            candidate = bizno(p[7]) if len(p) == 8 else ""
        if not name and not number:
            raise SourceError("missing_corp_identity")
        out.append({"name": name, "number": number, "role": role,
                    "number_candidate_unverified": candidate})
    return out

def agencies(raw):
    out = []
    for p in packed(raw):
        if isinstance(p, dict):
            cd, name = val(p, "dminsttCd", "dmndInsttCd"), val(p, "dminsttNm", "dmndInsttNm")
        else:
            if len(p) < 3 or not p[0].isdigit():
                raise SourceError("unknown_agency_layout")
            cd, name = p[1:3]
        if not name and not cd:
            raise SourceError("missing_agency_identity")
        out.append({"code": cd, "name": name})
    return out

def projection(row):
    from sionlab_procurement.client import scrub
    original=json.dumps(row,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False)
    result = {k:v for k,v in scrub(row).items() if not k.startswith("g2b")}
    # This is a canonical JSON value fingerprint, NOT an HTTP wire-byte hash.
    # Hand it to the private provenance ledger separately from business content.
    result["g2bOriginalRowSHA256"]=hashlib.sha256(original.encode("utf-8")).hexdigest()
    for k in list(result):
        if k.lower().endswith(("adrs", "addr", "address")) or k.lower() in {"crdtrnm", "mkrnm"}:
            del result[k]
    if "corpList" in row:
        result["g2bBusinessParties"] = parties(row["corpList"])
    if "dminsttList" in row:
        result["g2bDemandAgencies"] = agencies(row["dminsttList"])
    return result

def project_payload(data):
    # Preserve header/envelope errors for upstream validation. Never serialize
    # the original parsed payload out of this transport hook.
    try:
        body = data["response"]["body"]
        items = body["items"]
        node, key = (items, "item") if isinstance(items, dict) and "item" in items else (body, "items")
        items = node[key]
        if isinstance(items, list):
            node[key] = [projection(r) if isinstance(r, dict) else r for r in items]
        elif isinstance(items, dict) and items:
            node[key] = projection(items)
    except (KeyError, TypeError):
        pass
    return data

class Wire:
    def __init__(self, key, fixture=None):
        from sionlab_procurement.client import Client
        class ProjectedClient(Client):
            def _fetch(self, url, params):
                return project_payload(super()._fetch(url, params))
        if fixture is None and not key:
            raise SourceError("missing_api_key")
        self.client = ProjectedClient(key, interval=1, transport=(
            (lambda url, params: project_payload(fixture(url, params))) if fixture else None))

    def get(self, stream, day, page=1, size=100, identifier=None):
        from sionlab_procurement.service import prepare
        params = {}
        date_arg = day
        if stream.kind == "std_award":
            params["bsnsDivCd"] = BUSINESS[stream.business][1]
        if stream.kind == "process":
            if not identifier or not identifier[0]:
                raise SourceError("process_requires_bid")
            params = {"inqryDiv": "1", "bidNtceNo": identifier[0]}
            if identifier[1]:
                params["bidNtceOrd"] = identifier[1]
            date_arg = None
        svc, op, query = prepare(stream.service,
            stream.business if stream.business in BUSINESS else "goods", stream.op,
            date_arg, date_arg, params, page, size)
        ans = self.client.request(svc, op, query)
        if not ans["ok"]:
            raise SourceError(ans["reason"])
        total, rows = ans["source_total_count"], ans["data"]
        if len(rows) != max(0, min(size, total - (page - 1) * size)):
            raise SourceError("page_count_mismatch")
        return total, rows

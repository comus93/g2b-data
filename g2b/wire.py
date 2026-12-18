"""Use pinned SIONLAB Client for HTTPS, pacing, validation and safe error decoding.
Project the *official* aggregate contract fields before upstream drops them. Private
JSON is a contact-minimized source representation, not a byte-exact archive.
"""
import re
import json
import hashlib
import errno
import socket
import ssl
from time import monotonic_ns
from urllib.error import HTTPError, URLError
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

NETWORK_ERRORS = frozenset({
    "dns_resolution_failed", "tls_validation_failed", "tls_protocol_error",
    "network_timeout", "connection_refused", "connection_reset",
    "network_unreachable", "network_error", "transport_error",
})
DECODE_ERRORS = frozenset({"invalid_json_response", "response_too_large"})
VALIDATION_ERRORS = frozenset({
    "missing_api_key", "missing_or_invalid_total_count", "invalid_items_shape",
    "missing_page", "inconsistent_total_count", "page_item_count_exceeds_reported_total",
    "page_size_mismatch", "page_number_mismatch", "malformed_api_response",
})
HTTP_ERROR = re.compile(r"http_[1-5][0-9]{2}")
API_ERROR = re.compile(r"api_error_(?:[0-9]{1,3}|unknown)")

def native_reason(value):
    if isinstance(value, str) and (value in NETWORK_ERRORS | DECODE_ERRORS | VALIDATION_ERRORS
            or HTTP_ERROR.fullmatch(value) or API_ERROR.fullmatch(value)):
        return value
    return "upstream_error_unspecified"

def transport_reason(exc):
    """Classify only by stdlib exception type/errno, never repr/str or response."""
    if isinstance(exc, HTTPError):
        r=native_reason("http_"+str(exc.code)) if type(exc.code) is int else "upstream_error_unspecified"
        return r
    # urllib usually wraps one OSError. Cap unwrapping and do not
    # inspect URL-bearing text if no typed cause is available.
    for _ in range(3):
        if not isinstance(exc,URLError) or not isinstance(exc.reason,OSError) or exc.reason is exc:
            break
        exc=exc.reason
    if isinstance(exc, ssl.SSLCertVerificationError):
        return "tls_validation_failed"
    if isinstance(exc, ssl.SSLError):
        return "tls_protocol_error"
    if isinstance(exc, socket.gaierror):
        return "dns_resolution_failed"
    if isinstance(exc, TimeoutError) or getattr(exc,"errno",None)==errno.ETIMEDOUT:
        return "network_timeout"
    if isinstance(exc, ConnectionRefusedError) or getattr(exc,"errno",None)==errno.ECONNREFUSED:
        return "connection_refused"
    if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)) or getattr(exc,"errno",None) in (
            errno.ECONNRESET, errno.ECONNABORTED, errno.EPIPE):
        return "connection_reset"
    if getattr(exc,"errno",None) in (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN):
        return "network_unreachable"
    return "network_error"

class Wire:
    def __init__(self, key, fixture=None):
        from sionlab_procurement.client import Client, failure
        if fixture is None and not key:
            raise SourceError("missing_api_key")
        self.diagnostic={}
        outer=self
        class ProjectedClient(Client):
            def _fetch(self, url, params):
                # Keep the pinned opener, verified TLS, timeouts, pacing,
                # redirect policy and parser. The wrapper doesn't retry or
                # inspect/log URL, IP, body, exception text or credentials.
                probe=outer.diagnostic
                probe["wire_attempts"]+=1
                probe["stage"]="native_https"
                start=monotonic_ns()
                try:
                    response=super()._fetch(url,params)
                except HTTPError:
                    raise  # upstream safe HTTP status parser
                except OSError as exc:
                    code=transport_reason(exc)
                    probe["typed_native_failure"]=code
                    return failure(code)
                finally:
                    probe["wire_ms"]=(monotonic_ns()-start)//1_000_000
                probe["stage"]="projection"
                return project_payload(response)

        def fixture_transport(url,params):
            outer.diagnostic["stage"]="projection"
            return project_payload(fixture(url,params))

        self.client=ProjectedClient(key,interval=1,transport=fixture_transport if fixture is not None else None)

    def get(self, stream, day, page=1, size=100, identifier=None):
        from sionlab_procurement.service import prepare
        self.diagnostic={"stage":"request_parameters","wire_attempts":0,"wire_ms":None}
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
        try:
            svc, op, query = prepare(stream.service,
                stream.business if stream.business in BUSINESS else "goods", stream.op,
                date_arg, date_arg, params, page, size)
        except (ValueError,TypeError):
            raise SourceError("upstream_query_rejected") from None
        ans = self.client.request(svc, op, query)
        if not ans["ok"]:
            why=native_reason(ans.get("reason"))
            if why in {"connection_reset","network_timeout"} and self.diagnostic.get("typed_native_failure")!=why:
                # A provider payload cannot present itself as a socket exception.
                why="upstream_error_unspecified"
            self.diagnostic["stage"]=("native_https" if why in NETWORK_ERRORS or HTTP_ERROR.fullmatch(why)
              else "response_decode" if why in DECODE_ERRORS else "response_validate")
            raise SourceError(why)
        total, rows = ans["source_total_count"], ans["data"]
        if len(rows) != max(0, min(size, total - (page - 1) * size)):
            self.diagnostic["stage"]="response_validate"
            raise SourceError("page_count_mismatch")
        self.diagnostic["stage"]="complete"
        return total, rows

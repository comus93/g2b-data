"""One observational GET to the pinned official bids route, without key or query.

Status-line/headers only. No redirects, HTTP bodies, IP addresses, secrets, or logs
from third parties. A live HTTP status (including 4xx) demonstrates reachability
from one runner, not that authentication or data collection works.
"""
import errno
import http.client
import json
import socket
import ssl
from time import perf_counter

HOST="apis.data.go.kr"
PATH="/1230000/ad/BidPublicInfoService02/getBidPblancListInfoThng02"
TIMEOUT=7

def probe(conn_factory=http.client.HTTPSConnection):
    t0=perf_counter()
    report={"scope":"github_runner_direct_no_key","dns":"not_measured","tcp":"not_verified",
            "tls":"not_verified","http_status":None,"stage":"connect","cause":None}
    conn=None
    try:
        def tracked_connection(*a,**kw):
            raw=socket.create_connection(*a,**kw)
            report["dns"]="resolved"
            report["tcp"]="connected"
            return raw
        conn=conn_factory(HOST,443,timeout=TIMEOUT,context=ssl.create_default_context())
        conn._create_connection=tracked_connection
        conn.connect()
        report.update(dns="resolved",tcp="connected",tls="verified",stage="http_headers")
        connected=perf_counter()
        conn.request("GET",PATH,headers={"Accept":"application/json","Connection":"close",
                                        "User-Agent":"g2b-data-no-key-connectivity"})
        with conn.getresponse() as response:
            report["http_status"]=int(response.status)
        report["http_headers_ms"]=round((perf_counter()-connected)*1000)
        report["stage"]="http_status_observed"
    except socket.gaierror:
        report.update(dns="failed",cause="dns_resolution_failed")
    except ssl.SSLCertVerificationError:
        report.update(tls="failed",cause="tls_validation_failed")
    except ssl.SSLError:
        report.update(tls="failed",cause="tls_handshake_error")
    except TimeoutError:
        report["cause"]="network_timeout"
    except ConnectionRefusedError:
        report["cause"]="connection_refused"
    except ConnectionResetError:
        report["cause"]="connection_reset"
    except http.client.HTTPException:
        report["cause"]="invalid_http_response"
    except OSError as ex:
        report["cause"]="network_unreachable" if ex.errno in (errno.ENETUNREACH,errno.EHOSTUNREACH) else "network_error"
    finally:
        if conn is not None:
            try: conn.close()
            except OSError: pass
        report["elapsed_ms"]=round((perf_counter()-t0)*1000)
    return report

if __name__=="__main__":
    print(json.dumps(probe(),sort_keys=True))

"""Synthetic regex, diagnostics counters and no-key request regression checks."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import socket
import sqlite3
import ssl
import tempfile
import unittest
from ops.evidence import print_probe, safe_reason
from ops.no_key_probe import HOST, PATH, probe

class Response:
    status=403
    def __enter__(self):return self
    def __exit__(self,*a):return False
    def read(self,*a):raise AssertionError("must never read provider body")

class MockHttps:
    def __init__(self,domain,port,timeout,context,connect_error=None,response_error=None):
        self.domain=domain;self.port=port;self.timeout=timeout
        self.verify=context.verify_mode==ssl.CERT_REQUIRED and context.check_hostname
        self.tx=[]; self.connect_error=connect_error;self.response_error=response_error
    def connect(self):
        if self.connect_error: raise self.connect_error
    def request(self,method,path,headers=None):self.tx.append((method,path,headers))
    def getresponse(self):
        if self.response_error:raise self.response_error
        return Response()
    def close(self):pass

class Evidence(unittest.TestCase):
    def test_accept_pinned_enums_without_softening_redaction(self):
        from sionlab_procurement import client
        # Keep tests tied to pinned accepted names, not a free-text match.
        import inspect,re
        pinned=inspect.getsource(client)
        for candidate in re.findall(r"failure\('([a-z_]+)'\)",pinned):
            if candidate.endswith("_"):continue
            with self.subTest(candidate=candidate): self.assertEqual(safe_reason(candidate),candidate)
        for candidate in ("api_error_unknown","api_error_030","http_301","http_404","http_403","http_503"):
            self.assertEqual(safe_reason(candidate),candidate)
        for tainted in ("https://apis.data.go.kr?serviceKey=private","transport_error password","http_603","bogus_name","api_error_1234"):
            self.assertEqual(safe_reason(tainted),"unspecified")

    def test_usage_distinguishes_skipped_service_and_preserves_no_raw(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"x.db"
            with sqlite3.connect(p) as db:
                db.executescript("""CREATE TABLE smoke_results(service,op,total,page_rows,outcome);
                    CREATE TABLE quota_usage(kst_day,service,attempts);
                    CREATE TABLE smoke_diagnostics(run,service,stage,admitted_attempts,wire_attempts,elapsed_ms,wire_ms);
                    INSERT INTO smoke_diagnostics VALUES (1,'bids','native_https',1,1,29995,29990);
                    INSERT INTO smoke_diagnostics VALUES (1,'process','prerequisite',0,0,0,NULL);
                    INSERT INTO smoke_diagnostics VALUES (1,'awards','some-provider-text',0,0,5,NULL);
                    INSERT INTO quota_usage VALUES('2026-12-18','bids',1);
                    INSERT INTO smoke_results VALUES('bids','getBidPblancListInfoThng02',NULL,NULL,'transport_error');
                    INSERT INTO smoke_results VALUES('process','getCntrctProcssIntgOpenThng',NULL,NULL,'no_observed_bid_for_process');
                    INSERT INTO smoke_results VALUES('contracts','provider-text-not-safe',9,1,'invalid_json_response');""")
            out=io.StringIO()
            with redirect_stdout(out):self.assertFalse(print_probe(p,"2026-12-17"))
            value=out.getvalue()
            self.assertNotIn("provider-text-not-safe",value)
            p=json.loads(value.split(" ",2)[2])
            self.assertEqual(p["total_attempts"],1)
            self.assertEqual(p["services"]["bids"]["cause"],"transport_error")
            self.assertEqual(p["services"]["bids"]["attempts"],1)
            self.assertEqual(p["services"]["bids"]["wire_attempts"],1)
            self.assertEqual(p["services"]["bids"]["wire_ms"],29990)
            self.assertEqual(p["services"]["bids"]["stage"],"native_https")
            self.assertEqual(p["services"]["awards"]["stage"],"unspecified")
            self.assertNotIn("some-provider-text",value)
            self.assertIsNone(p["total_wire_attempts"])
            self.assertEqual(p["services"]["process"]["outcome"],"skipped")
            self.assertEqual(p["services"]["process"]["attempts"],0)

    def test_fixed_transport_verifies_tls_no_secret_body_or_query(self):
        con=[]
        def factory(*a,**kw):
            con.append(MockHttps(*a,**kw));return con[-1]
        r=probe(factory)
        c,=con
        self.assertEqual((c.domain,c.port),(HOST,443));self.assertTrue(c.verify)
        sent,=c.tx
        self.assertEqual(sent[:2],("GET",PATH))
        self.assertNotIn("?",sent[1])
        self.assertNotIn("Authorization",sent[2])
        self.assertEqual(r["http_status"],403)
        self.assertEqual(r["tls"],"verified")

    def test_transport_error_types_are_distinct_without_exception_strings(self):
        for error,expected in [(socket.gaierror("private DNS"),"dns_resolution_failed"),
            (TimeoutError("private remote URL"),"network_timeout"),
            (ssl.SSLCertVerificationError("private cert"),"tls_validation_failed")]:
            con=[]
            def factory(*a,**kw):
                con.append(MockHttps(*a,**kw,connect_error=error));return con[-1]
            output=probe(factory)
            self.assertEqual(output["cause"],expected)
            self.assertEqual(con[0].tx,[])
            self.assertNotIn("private",json.dumps(output))

if __name__=="__main__":unittest.main()

"""Real scoped queries. No authentication decisions from span attributes."""
import json
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

lab = Path(sys.argv[1])
log = (lab / "tenant.log").read_text()
ids = {name: (tid, sid) for name, tid, sid in re.findall(
    r"tenant lab ([a-z-]+) trace=([0-9a-f]{32}) span=([0-9a-f]{16})", log)}
assert set(ids) == {"a-shared", "b-shared", "a-only", "b-only", "denied-a", "denied-b"}
assert ids["a-shared"][0] == ids["b-shared"][0]
assert ids["a-shared"][1] != ids["b-shared"][1]
assert log.count("Runtime OTLP span export failed") == 2
tokens = [(lab / scope / "token").read_text().strip() for scope in ("a", "b")]
assert len(set(tokens)) == 2 and all(re.fullmatch(r"[0-9a-f]{64}", token) for token in tokens)
assert all(token not in log for token in tokens), "disposable credential leaked into client log"
assert "scheme or token does not match" not in log


def context(client):
    ctx = ssl.create_default_context(cafile=str(lab / "server.pem"))
    if client:
        ctx.load_cert_chain(lab / client / "client.pem", lab / client / "client.key")
    return ctx


def trace_spans(body):
    def children(obj, key):
        if not isinstance(obj, dict) or not isinstance(obj.get(key), list):
            raise ValueError(f"malformed Jaeger v3 response: expected {key} array")
        return obj[key]

    result = body.get("result") if isinstance(body, dict) else None
    spans = [span for resource in children(result, "resourceSpans")
             for scope in children(resource, "scopeSpans")
             for span in children(scope, "spans")]
    if any(not isinstance(span, dict) for span in spans):
        raise ValueError("malformed Jaeger v3 response: expected span object")
    return spans


def query(scope, client, tid, claimed):
    port = {"a": 17686, "b": 27686}[scope]
    req = urllib.request.Request(f"https://127.0.0.1:{port}/api/v3/traces/{tid}",
                                 headers={"x-tenant": claimed})
    try:
        with urllib.request.urlopen(req, context=context(client), timeout=3) as response:
            return trace_spans(json.load(response))
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise


def require_span(scope, name):
    tid, sid = ids[name]
    other = "b" if scope == "a" else "a"
    for _ in range(30):
        rows = query(scope, scope, tid, other)
        if rows:
            assert len(rows) == 1 and rows[0]["spanId"].lower() == sid
            assert rows[0]["traceId"].lower() == tid
            assert rows[0]["parentSpanId"].lower() == "00f067aa0ba902b7"
            attrs = {a["key"]: a["value"] for a in rows[0].get("attributes", [])}
            assert attrs["tenant.id"]["stringValue"] == "tenant-" + other
            return
        time.sleep(1)
    raise AssertionError("missing scoped span " + name)


for scope in ("a", "b"):
    other = "b" if scope == "a" else "a"
    require_span(scope, scope + "-shared")
    require_span(scope, scope + "-only")
    for name in (other + "-only", "denied-a", "denied-b"):
        assert not query(scope, scope, ids[name][0], other), "cross-scope or denied trace visible"
    for client in (other, None):
        try:
            query(scope, client, ids[scope + "-only"][0], scope)
        except urllib.error.URLError as e:
            assert isinstance(e.reason, ssl.SSLError), "not a TLS authentication rejection"
        except ssl.SSLError:
            pass
        else:
            raise AssertionError("cross-scope or missing client certificate accepted")
print("PASS isolated tenant lab: same Trace ID scoped to separate stores, spoofed attributes ignored for routing, cross-token denied, cross/missing query certificate denied")

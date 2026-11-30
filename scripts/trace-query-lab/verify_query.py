"""Independent readback through the stable Jaeger v3 trace query API."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path


def fetch(trace_id, count):
    url = "http://127.0.0.1:16686/api/v3/traces/" + trace_id
    for _ in range(60):
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                data = json.load(response)
            rows = [
                (resource, span)
                for resource in data["result"]["resourceSpans"]
                for scope in resource["scopeSpans"]
                for span in scope["spans"]
            ]
            if len(rows) >= count:
                return rows
        except (urllib.error.URLError, TimeoutError):
            pass
        time.sleep(1)
    raise AssertionError("trace query did not return expected span count")


def attrs(obj):
    return {item["key"]: item["value"] for item in obj.get("attributes", [])}


def main():
    trace_id = os.environ.get("RUNTIME_QUERY_LAB_TRACE_ID", "8bf92f3577b34da6a3ce929d0e0e4736")
    assert trace_id in ("8bf92f3577b34da6a3ce929d0e0e4736", "9bf92f3577b34da6a3ce929d0e0e4736")
    admission, retry = (Path(p).read_text() for p in sys.argv[1:])
    accepted = re.search(r"lab span runtime\.collector\.lab\.accepted trace=([0-9a-f]{32}) span=([0-9a-f]{16})", admission)
    assert accepted, "missing accepted span identity"
    for forbidden in ("test-only-runtime-token-0123456789abcdef", "wrong-test-token-0123456789abcdef", "scheme or token does not match"):
        assert forbidden not in admission, "credential or denial text in client log"
    assert admission.count("Runtime OTLP span export failed") >= 2
    rows = fetch(accepted[1], 1)
    assert len(rows) == 1, "denied span was admitted"
    resource, span = rows[0]
    assert span["name"] == "runtime.collector.lab.accepted"
    assert span["spanId"].lower() == accepted[2]
    assert span["traceId"].lower() == accepted[1]
    assert span["parentSpanId"].lower() == "00f067aa0ba902b7"
    identities = re.findall(r"query lab attempt=(\d+) trace=([0-9a-f]{32}) span=([0-9a-f]{16})", retry)
    assert len(identities) == 2 and all(t == trace_id for _, t, _ in identities), "ambiguous retry identities"
    expected = {int(a): s for a, _, s in identities}
    assert set(expected) == {1, 2} and len(set(expected.values())) == 2
    rows = fetch(trace_id, 2)
    assert len(rows) == 2, "unexpected retry span count"
    found = set()
    for resource, span in rows:
        assert attrs(resource["resource"])["service.name"]["stringValue"] == "agent-runtime"
        a = attrs(span)
        attempt = int(a["runtime.temporal.activity.attempt"]["intValue"])
        assert attempt not in found and span["spanId"].lower() == expected[attempt]
        found.add(attempt)
        assert span["traceId"].lower() == trace_id
        assert span["parentSpanId"].lower() == "00f067aa0ba902b7"
        assert a["runtime.temporal.activity.name"]["stringValue"] == "InvokeDecision"
        assert not span.get("events")
        assert not span.get("status", {}).get("message")
        assert not any(k.startswith("gen_ai.") for k in a)
        assert "synthetic-private-error-query-lab" not in json.dumps(span)
    assert found == {1, 2}
    print("PASS Jaeger v3 exact Trace ID readback: one authenticated span, two distinct retry spans, correct parent and attempts")


if __name__ == "__main__":
    main()

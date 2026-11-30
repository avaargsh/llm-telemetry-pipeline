import ast
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

source = Path(__file__).with_name("verify_tenants.py")
tree = ast.parse(source.read_text())
nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in {"query", "trace_spans"}]
state = {"json": json, "urllib": urllib, "context": lambda _: None}
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), state)

class QueryContract(unittest.TestCase):
    def query(self, payload):
        with patch.object(urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(payload).encode())):
            return state["query"]("a", "a", "a"*32, "b")

    def test_valid_empty(self):
        self.assertEqual([], self.query({"result": {"resourceSpans": []}}))

    def test_found(self):
        span = {"traceId": "a"*32, "spanId": "b"*16}
        self.assertEqual([span], self.query({"result": {"resourceSpans":[{"scopeSpans":[{"spans":[span]}]}]}}))

    def test_http_404_remains_empty(self):
        with patch.object(urllib.request, "urlopen", side_effect=urllib.error.HTTPError("fake",404,"missing",None,None)):
            self.assertEqual([], state["query"]("a", "a", "a"*32, "b"))

    def test_malformed_success_is_not_absence(self):
        for data in ({}, {"result":{"resourceSpans":{}}}, {"result":{"resourceSpans":[{}]}},
                     {"result":{"resourceSpans":[{"scopeSpans":[{}]}]}},
                     {"result":{"resourceSpans":[{"scopeSpans":[{"spans":[None]}]}]}}):
            with self.subTest(data=data), self.assertRaisesRegex(ValueError,"malformed Jaeger v3"):
                self.query(data)

if __name__ == "__main__":
    unittest.main()

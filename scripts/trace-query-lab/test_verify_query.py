import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import verify_query

TRACE = '8bf92f3577b34da6a3ce929d0e0e4736'
OTHER = '9bf92f3577b34da6a3ce929d0e0e4736'
ADMISSION = 'a' * 32
PARENT = '00f067aa0ba902b7'


def line(attempt, trace, span):
    return f'query lab attempt={attempt} trace={trace} span={span}\n'


class RetryLogContract(unittest.TestCase):
    def verify(self, retry):
        admitted = {'name': 'runtime.collector.lab.accepted', 'spanId': 'c' * 16,
                    'traceId': ADMISSION, 'parentSpanId': PARENT}
        resource = {'resource': {'attributes': [{'key': 'service.name',
                                                   'value': {'stringValue': 'agent-runtime'}}]}}
        spans = [(resource, {'spanId': sid, 'traceId': TRACE, 'parentSpanId': PARENT,
                            'attributes': [{'key': 'runtime.temporal.activity.attempt',
                                            'value': {'intValue': str(attempt)}},
                                           {'key': 'runtime.temporal.activity.name',
                                            'value': {'stringValue': 'InvokeDecision'}}]})
                 for attempt, sid in ((1, 'a' * 16), (2, 'b' * 16))]
        with tempfile.TemporaryDirectory() as tmp:
            admission_path = Path(tmp) / 'admission.log'
            retry_path = Path(tmp) / 'retry.log'
            admission_path.write_text(f'lab span runtime.collector.lab.accepted trace={ADMISSION} span={"c" * 16}\n'
                                      + 'Runtime OTLP span export failed\n' * 2)
            retry_path.write_text(retry)
            with patch.dict(os.environ, {'RUNTIME_QUERY_LAB_TRACE_ID': TRACE}), \
                    patch.object(sys, 'argv', ['verify_query.py', str(admission_path), str(retry_path)]), \
                    patch.object(verify_query, 'fetch', side_effect=[[(None, admitted)], spans]):
                verify_query.main()

    def test_exact_pair(self):
        self.verify(line(1, TRACE, 'a' * 16) + line(2, TRACE, 'b' * 16))

    def test_duplicate_attempt_rejected(self):
        with self.assertRaises(AssertionError):
            self.verify(line(1, TRACE, 'd' * 16) + line(1, TRACE, 'a' * 16) + line(2, TRACE, 'b' * 16))

    def test_other_trace_rejected(self):
        with self.assertRaises(AssertionError):
            self.verify(line(1, TRACE, 'a' * 16) + line(2, TRACE, 'b' * 16) + line(1, OTHER, 'd' * 16))

    def test_duplicate_identical_row_rejected(self):
        with self.assertRaises(AssertionError):
            self.verify(line(1, TRACE, 'a' * 16) * 2 + line(2, TRACE, 'b' * 16))


if __name__ == '__main__':
    unittest.main()

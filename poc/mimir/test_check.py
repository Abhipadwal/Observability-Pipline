"""Exercise response handling without a running Mimir instance."""
import json
import unittest
from unittest.mock import Mock
from check import probe


def vector(value):
    rows=[] if value is None else [{'metric':{},'value':[1700000000,str(value)]}]
    return json.dumps({'status':'success','data':{'resultType':'vector','result':rows}})


class ProbeTests(unittest.TestCase):
    def test_ready_empty(self):
        fetch=Mock(side_effect=['ready',vector(1),vector(None)])
        probe(fetch)
        self.assertEqual(fetch.call_count,3)
        self.assertIn('host_cpu_utilization_percent',fetch.call_args.args[0])

    def test_empty_after_writer(self):
        with self.assertRaisesRegex(ValueError,'No current'):
            probe(Mock(side_effect=['ready',vector(1),vector(None)]),True)

    def test_data(self):
        probe(Mock(side_effect=['ready',vector(1),vector(72.5)]),True)

    def test_control(self):
        with self.assertRaisesRegex(ValueError,'control'):
            probe(Mock(side_effect=['ready',vector(0)]))

    def test_not_ready(self):
        fetch=Mock(side_effect=ConnectionRefusedError())
        with self.assertRaises(ConnectionRefusedError):
            probe(fetch)
        fetch.assert_called_once_with('http://127.0.0.1:9009/ready')

    def test_query_error(self):
        with self.assertRaisesRegex(ValueError,'Unexpected'):
            probe(Mock(side_effect=['ready','{"status":"error"}']))

import json
import time
import unittest
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse
from check_loki import QUERY, probe


def response(empty=False, timestamp=None, **extra):
    stream = {"service_name":"checkout-demo", "region":"lab", "level":"error", **extra}
    rows = [[str(timestamp or time.time_ns()), "Payment timeout"]]
    return json.dumps({"status":"success", "data":{"resultType":"streams",
        "result":[] if empty else [{"stream":stream, "values":rows}]}})


class LokiChecks(unittest.TestCase):
    def test_query(self):
        get = Mock(side_effect=["ready\n",response()])
        self.assertEqual(probe(get, True),1)
        url = urlparse(get.call_args.args[0])
        self.assertEqual(url.path,"/loki/api/v1/query_range")
        args = parse_qs(url.query)
        self.assertEqual(args["query"], [QUERY])
        self.assertEqual(int(args["end"][0])-int(args["start"][0]),300_000_000_000)

    def test_empty_before_writer(self):
        self.assertEqual(probe(Mock(side_effect=["ready",response(empty=True)])),0)

    def test_missing_after_writer(self):
        with self.assertRaisesRegex(ValueError,"No recent"):
            probe(Mock(side_effect=["ready",response(empty=True)]),True)

    def test_not_ready(self):
        get = Mock(return_value="starting")
        with self.assertRaisesRegex(ValueError,"readiness"):
            probe(get)
        get.assert_called_once()

    def test_query_error(self):
        with self.assertRaisesRegex(ValueError,"LogQL"):
            probe(Mock(side_effect=["ready",'{"status":"error"}']))

    def test_request_id_as_label(self):
        with self.assertRaisesRegex(ValueError,"allowlist"):
            probe(Mock(side_effect=["ready",response(request_id="unique")]))

    def test_wrong_timestamp_units(self):
        with self.assertRaisesRegex(ValueError,"Timestamp"):
            probe(Mock(side_effect=["ready",response(timestamp=int(time.time()))]))

    def test_offline(self):
        with self.assertRaises(ConnectionRefusedError):
            probe(Mock(side_effect=ConnectionRefusedError()))

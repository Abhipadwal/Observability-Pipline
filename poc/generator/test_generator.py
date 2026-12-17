import unittest
import sqlite3
import tempfile
import json
from unittest.mock import Mock, patch
import generator as g


class GeneratorTests(unittest.TestCase):
    def config(self,scenario):
        return g.options(["--scenario",scenario,"--metrics","100","--logs","10",
                          "--seconds","60","--start","10","--length","20","--factor","2"])

    def test_combined(self):
        with patch.object(g,"urlopen",side_effect=AssertionError("unexpected network")):
            s=g.preview(self.config("combined"))["generated"]
        self.assertEqual(s,dict(metrics=8000,logs=800,tagged_metrics=800,tagged_logs=80,
                              attempts=6000,failures=200,direct_events=1,count_windows=6))

    def test_spike_boundaries(self):
        a=self.config("spike")
        for t,n in [(9,110),(10,220),(29,220),(30,110)]:
            self.assertEqual(sum(k for _,_,k in g.batches(a,t,100,"demo")),n)

    def test_cardinality(self):
        s=g.preview(self.config("cardinality"))["generated"]
        self.assertEqual((s["tagged_metrics"],s["tagged_logs"]),(400,40))
        self.assertEqual(s["direct_events"],0)

    def test_payments(self):
        a=self.config("failure")
        counts=[e["failures"] for t in range(60) for k,e in g.critical(a,t,1,"r") if k=="critical-inputs"]
        self.assertEqual(counts,[10,80,80,10,10,10])

    def test_partial_window(self):
        a=self.config("normal")
        a.seconds=13
        s=g.preview(a)["generated"]
        self.assertEqual((s["attempts"],s["count_windows"]),(1300,2))

    def test_batches(self):
        for sig,obj,n in g.batches(self.config("combined"),10,100,"demo"):
            self.assertLessEqual(n,100)
            self.assertLess(len(json.dumps(obj).encode()),1048576)

    def test_replay(self):
        with tempfile.TemporaryDirectory() as d:
            path=d+"/db"
            db=sqlite3.connect(path)
            db.execute("CREATE TABLE pending(topic TEXT,payload TEXT)")
            g.enqueue(db,[("critical-events",{"id":"original"})])
            p=Mock()
            p.flush.return_value=1
            g.drain(db,p)
            db.close()
            db=sqlite3.connect(path)
            self.assertEqual(db.execute("SELECT count(*) FROM pending").fetchone()[0],1)
            p.flush.return_value=0
            p.produce.side_effect=lambda *a,**kw:kw["on_delivery"](None,None)
            g.drain(db,p)
            self.assertEqual(db.execute("SELECT count(*) FROM pending").fetchone()[0],0)
            self.assertEqual(p.produce.call_args_list[0].kwargs["value"],p.produce.call_args_list[1].kwargs["value"])
            db.close()

    def test_otlp_schema(self):
        try:
            from google.protobuf.json_format import ParseDict
            from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
            from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
        except ImportError:
            self.skipTest("optional opentelemetry-proto package missing")
        for sig,obj,n in g.batches(self.config("combined"),10,1700000000000000000,"demo"):
            target=ExportMetricsServiceRequest() if sig=="metrics" else ExportLogsServiceRequest()
            ParseDict(obj,target)
            self.assertGreater(target.ByteSize(),0)

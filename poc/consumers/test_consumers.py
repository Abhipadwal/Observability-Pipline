import contextlib
import io
import json
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import Mock
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"generator"))
import generator as gen
import consumer as c


class Tests(unittest.TestCase):
    def setUp(self):
        args=gen.options(["--metrics","6","--logs","10","--scenario","normal"])
        self.raw={k:json.dumps(obj).encode() for k,obj,n in gen.batches(args,0,1700000000000000000,"test")}
        self.db=sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.msg=Mock()
        self.msg.value.return_value=self.raw["logs"]
        self.msg.topic.return_value="application-logs"
        self.msg.partition.return_value=0
        self.msg.offset.return_value=27
        self.client=Mock()
        self.client.commit.return_value=[]
        output=contextlib.redirect_stdout(io.StringIO())
        output.__enter__()
        self.addCleanup(output.__exit__,None,None,None)

    def test_remote_write(self):
        rows=c.decode("metrics",self.raw["metrics"])
        body,headers=c.encode("metrics",rows)
        req=c.WriteRequest.FromString(c.snappy.decompress(body))
        self.assertEqual(len(req.timeseries),6)
        self.assertEqual(req.timeseries[0].labels[0].value,"host_cpu_utilization_percent")
        self.assertEqual(req.timeseries[0].samples[0].timestamp,1700000000000)
        self.assertEqual(headers["Content-Encoding"],"snappy")

    def test_loki(self):
        rows=c.decode("logs",self.raw["logs"])
        payload=json.loads(c.encode("logs",rows)[0])
        self.assertEqual(len(payload["streams"]),2)
        first=payload["streams"][0]
        self.assertEqual(first["stream"],dict(service_name="checkout-demo",level="error",region="lab"))
        self.assertEqual(first["values"][0],["1700000000000000000","Payment timeout"])

    def test_sort(self):
        self.assertEqual(json.loads(c.encode("logs",[("debug",2,"b"),("debug",1,"a")])[0])
                         ["streams"][0]["values"],[["1","a"],["2","b"]])

    def test_invalid_dimension(self):
        raw=self.raw["metrics"].replace(b'host.name',b'request.id')
        with self.assertRaises(ValueError):
            c.decode("metrics",raw)

    def test_retry(self):
        mock=Mock(side_effect=[429,503,204])
        wait=Mock()
        self.assertIsNone(c.deliver("logs",[("debug",1,"a")],mock,wait))
        self.assertEqual(wait.call_count,2)

    def test_split(self):
        mock=Mock(side_effect=[413,204,204])
        self.assertIsNone(c.deliver("logs",[("debug",1,"a")]*2,mock))
        self.assertEqual(mock.call_count,3)

    def test_unavailable(self):
        mock=Mock(return_value=503)
        with self.assertRaises(RuntimeError):
            c.handle("logs",self.client,self.msg,self.db,lambda k,r:c.deliver(k,r,mock,Mock()))
        self.assertEqual(mock.call_count,4)
        self.client.commit.assert_not_called()

    def test_commit_after_write(self):
        def write(k,r):
            self.client.commit.assert_not_called()
        c.handle("logs",self.client,self.msg,self.db,write)
        self.client.commit.assert_called_once_with(message=self.msg,asynchronous=False)

    def test_invalid_batch_replay(self):
        self.msg.value.return_value=b"{"
        for _ in range(2):
            c.handle("logs",self.client,self.msg,self.db)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM rejects").fetchone()[0],1)

    def test_sink_rejection(self):
        c.handle("logs",self.client,self.msg,self.db,lambda k,r:"HTTP 400")
        self.assertEqual(self.db.execute("SELECT payload FROM rejects").fetchone()[0],self.raw["logs"])
        self.client.commit.assert_called_once()

    def test_full_quarantine(self):
        for idx in range(100):
            self.msg.offset.return_value=idx
            c.quarantine(self.db,self.msg,"test")
        self.msg.offset.return_value=100
        self.msg.value.return_value=b"bad"
        with self.assertRaises(RuntimeError):
            c.handle("logs",self.client,self.msg,self.db)
        self.client.commit.assert_not_called()

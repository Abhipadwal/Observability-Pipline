import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

for folder in ("pressure","alerts","generator","consumers"):
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/folder))
import control
import gateway
import notify
import generator
import consumer


class Path(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path=self.temp.name+"/events.db"
        self.db=notify.connect(self.path)
        self.addCleanup(self.db.close)
        self.event=dict(id="test-1",source="checkout-demo",severity="P0",rule="gateway",
                        summary="Payment unavailable",transition="firing",unix_ns="123")
        redirect=contextlib.redirect_stdout(io.StringIO())
        redirect.__enter__()
        self.addCleanup(redirect.__exit__,None,None,None)

    def test_loki_down(self):
        metrics,logs=control.Policy(),control.Policy()
        for t in (100,105,110,115):
            info=dict(at=t)
            self.assertEqual(metrics.step(t,.1,.1,info,True)["mode"],0)
            logs.step(t,.1,.1,info,False)
        self.assertEqual(logs.mode,3)
        for t in (120,239,240,360,480):
            logs.step(t,.1,.1,dict(at=t),True)
            self.assertEqual(logs.mode,{120:3,239:3,240:2,360:1,480:0}[t])

    def test_escalation(self):
        for index,values in enumerate(((.6,.75,.85),(30,120,300),(.01,.05,1),(.65,.75,.85))):
            for level,v in enumerate(values,1):
                data=[0]*5
                data[index]=v
                self.assertEqual(control.severity(*data),2 if index==2 and level==3 else level)

    def test_stale_policy(self):
        self.assertEqual(gateway.mode({"mode":0,"at":100},116,.3),2)
        self.assertEqual(gateway.mode({"mode":3,"at":100},116,.3),3)

    def test_log_reduction(self):
        a=generator.options(["--logs","100","--metrics","0","--scenario","normal"])
        _,obj,_=next(generator.batches(a,0,1,"test"))
        gate=gateway.Gate()
        for mode in (2,3):
            seen,out=gate.apply("logs",obj,mode,1)
            self.assertEqual((seen,len(out)),(100,10))
            self.assertTrue(all(x["severityText"]=="ERROR" for x in out))

    def test_budget(self):
        g=gateway.Gate()
        self.assertTrue(g.admit("logs","a"*16000,0,3))
        self.assertFalse(g.admit("logs","a"*18000,0,3))
        self.assertTrue(g.admit("metrics","a"*18000,0,3))

    def test_rollup_to_remote_write(self):
        gate=gateway.Gate()
        a=generator.options(["--metrics","6","--logs","0","--scenario","normal"])
        for i in range(10):
            kind,obj,_=next(generator.batches(a,i,(100+i)*10**9,"test"))
            seen,out=gate.apply(kind,obj,1,100+i)
            self.assertEqual((seen,len(out)),(6,2))
        self.assertEqual(gate.flush(109),[])
        out=gate.flush(110)
        self.assertEqual(len(out),20)
        self.assertEqual(out[3]["gauge"]["dataPoints"][0]["asDouble"],10)
        prod=Mock()
        prod.produce.side_effect=lambda *a,**k:k["on_delivery"](None,None)
        prod.flush.return_value=0
        gateway.publish(prod,"metrics",out)
        rows=consumer.decode("metrics",prod.produce.call_args.kwargs["value"])
        self.assertEqual(len(rows),20)
        self.assertTrue(consumer.encode("metrics",rows)[0])

    def test_receipt_after_restart(self):
        notify.enqueue(self.db,self.event,100)
        api=Mock(return_value=True)
        notify.send_one(self.db,100,api)
        self.db.close()
        with contextlib.closing(notify.connect(self.path)) as db:
            self.assertIsNone(db.execute("SELECT receipt FROM events").fetchone()[0])
            notify.send_one(db,130,api)
            self.assertEqual(api.call_count,2)
            msg={"alerts":[api.call_args.args[0]]}
            notify.accept(db,msg,131)
            notify.accept(db,msg,132)
            notify.enqueue(db,self.event,133)
            self.assertEqual(db.execute("SELECT receipt FROM events").fetchall(),[(131,)])

    def test_unavailable_alertmanager(self):
        notify.enqueue(self.db,self.event,100)
        notify.send_one(self.db,100,lambda x:False)
        self.assertEqual(self.db.execute("SELECT receipt,next_try FROM events").fetchone(),(None,101))

    def test_no_early_commit(self):
        client=Mock()
        msg=Mock()
        msg.value.return_value=b"bad"
        with self.assertRaises(ValueError):
            notify.persist(self.db,client,msg,1)
        client.commit.assert_not_called()

    def test_order(self):
        for e in [self.event,dict(self.event,id="test-2",transition="resolved"),
                  dict(self.event,id="test-3",rule="failure-rate")]:
            notify.enqueue(self.db,e,100)
        api=Mock(return_value=True)
        for t in (100,101,102):
            notify.send_one(self.db,t,api)
        self.assertEqual([call.args[0]["labels"]["event_id"] for call in api.call_args_list],["test-1","test-3"])

    @unittest.skipUnless(os.getenv("REPLAY_CP"),"requires compiled Kafka Streams test classpath")
    def test_through_kafka_topology(self):
        args=generator.options(["--scenario","failure","--start","0","--length","60"])
        data="".join(k+"\t"+json.dumps(v)+"\n" for t in range(120)
                     for k,v in generator.critical(args,t,(1700000000+t)*10**9,"checkouttest"))
        output=subprocess.run(["java","-cp",os.environ["REPLAY_CP"],"Replay"],input=data,
                              capture_output=True,text=True,check=True).stdout
        received=[]
        for i,line in enumerate(output.splitlines()):
            e=json.loads(line)
            notify.enqueue(self.db,e,100+i)
            client=Mock(return_value=True)
            notify.send_one(self.db,100+i,client)
            notify.accept(self.db,{"alerts":[client.call_args.args[0]]},100+i)
            received.append((e["rule"],e["transition"]))
        self.assertEqual(received,[("gateway","firing"),("failure-rate","firing"),("failure-rate","resolved")])
        self.assertEqual(self.db.execute("SELECT count(receipt) FROM events").fetchone()[0],3)

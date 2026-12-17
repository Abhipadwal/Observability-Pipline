"""Single HTTP worker, bounded gauge rollups and independent per-route policies."""
import hashlib
import json
import os
import time
from http.server import HTTPServer,BaseHTTPRequestHandler
from pathlib import Path
from control import load,save,severity,NAMES

TOPICS={"metrics":"metrics","logs":"application-logs"}
FIELDS=("min","max","sum","count","last")
GAUGES={"host.cpu.utilization","host.memory.utilization","network.bandwidth",
        "network.packet_loss","network.latency","checkout.response_time"}


def mode(policy,now,ram):
    return max(policy.get("mode",0),2 if now-policy.get("at",0)>15 else 0,
               severity(policy.get("disk",0),0,0,ram,0))


def memory():
    rss=int(Path("/proc/self/statm").read_text().split()[1])*os.sysconf("SC_PAGE_SIZE")
    return rss/(256*1024*1024)


def keep(record,level):
    error=record.get("severityText")=="ERROR"
    if level==0 or error:
        return True
    if level>1:
        return False
    digest=hashlib.sha256(json.dumps(record,sort_keys=True).encode()).digest()
    return int.from_bytes(digest[:4],"big")%10==0


class Gate:
    def __init__(self):
        self.windows={}
        self.budget={}

    def admit(self,kind,record,now,level):
        if level<3:
            return True
        # Finite per-route budget even when every input claims high priority.
        sec=int(now)
        at,used=self.budget.get(kind,(sec,0))
        size=len(json.dumps(record).encode())
        used=used if sec==at else 0
        if used+size>32768:
            return False
        self.budget[kind]=(sec,used+size)
        return True

    def flush(self,now,force=False):
        out=[]
        for key in list(self.windows):
            name,host,width,end=key
            if not force and end>now:
                continue
            lo,hi,total,count,last,stamp=self.windows.pop(key)
            for field,value in zip(FIELDS,(lo,hi,total,count,last)):
                point={"timeUnixNano":str(stamp),"asDouble":value,
                       "attributes":[{"key":"host.name","value":{"stringValue":host}}]}
                out.append({"name":f"{name}.rollup{width}.{field}","gauge":{"dataPoints":[point]}})
        return out

    def apply(self,kind,obj,level,now):
        out=[]
        seen=0
        suffix=kind.title()
        for group in obj["resource"+suffix]:
            attrs={x["key"]:x["value"].get("stringValue") for x in group["resource"]["attributes"]}
            if attrs!={"service.name":"checkout-demo"}:
                raise ValueError("unapproved resource")
            for scope in group["scope"+suffix]:
                if kind=="logs":
                    for row in scope["logRecords"]:
                        seen+=1
                        if keep(row,level) and self.admit(kind,row,now,level):
                            out.append(row)
                    continue
                for metric in scope["metrics"]:
                    name=metric["name"]
                    for point in metric["gauge"]["dataPoints"]:
                        seen+=1
                        labels={x["key"]:x["value"].get("stringValue") for x in point["attributes"]}
                        host=labels.get("host.name","")
                        if name not in GAUGES or set(labels)!={"host.name"} or not host.startswith("server-") or len(host)!=11 or not host[7:].isdigit():
                            continue
                        # Packet loss and response time are P1. Other gauges are P2.
                        if level==0 or name in ("network.packet_loss","checkout.response_time"):
                            if self.admit(kind,point,now,level):
                                out.append({"name":name,"gauge":{"dataPoints":[point]}})
                        elif level<3:
                            width=10 if level==1 else 60
                            stamp=int(point["timeUnixNano"])
                            end=(stamp//(width*10**9)+1)*width
                            key=(name,host,width,end)
                            if key not in self.windows and len(self.windows)>=1000:
                                continue
                            v=float(point["asDouble"])
                            lo,hi,total,n,last,ts=self.windows.get(key,(v,v,0,0,v,stamp))
                            self.windows[key]=(min(lo,v),max(hi,v),total+v,n+1,v if stamp>=ts else last,max(ts,stamp))
        return seen,out


def publish(producer,kind,rows):
    suffix=kind.title()
    resource={"attributes":[{"key":"service.name","value":{"stringValue":"checkout-demo"}}]}
    for i in range(0,len(rows),100):
        block=rows[i:i+100]
        while block:
            n=len(block)
            while True:
                scope={"metrics" if kind=="metrics" else "logRecords":block[:n]}
                body=json.dumps({"resource"+suffix:[{"resource":resource,"scope"+suffix:[scope]}]}).encode()
                if len(body)<900000:
                    break
                if n==1:
                    raise ValueError("oversize")
                n//=2
            delivered=[]
            producer.produce(TOPICS[kind],key="checkout-demo",value=body,
                             on_delivery=lambda err,msg,d=delivered:d.append(err))
            if producer.flush(2) or delivered!=[None]:
                raise RuntimeError("Kafka not acknowledged")
            block=block[n:]


class Handler(BaseHTTPRequestHandler):
    timeout=3
    def do_POST(self):
        kind=self.path.split("/")[-1]
        if kind not in TOPICS or self.path!="/v1/"+kind:
            return self.send_error(404)
        n=int(self.headers.get("Content-Length","0"))
        if not 0<n<=1048576:
            return self.send_error(413)
        now=time.time()
        policy=load(kind+"-policy")
        ram=memory()
        save("memory",{"ram":ram})
        if ram>=.85 or policy.get("disk",0)>=.90:
            return self.send_error(503)
        level=mode(policy,now,ram)
        try:
            seen,out=gate.apply(kind,json.loads(self.rfile.read(n)),level,now)
            publish(producer,kind,out)
        except (KeyError,TypeError,ValueError,AttributeError):
            return self.send_error(400)
        except (BufferError,RuntimeError,KafkaException):
            return self.send_error(503)
        print(json.dumps(dict(route=kind,mode=NAMES[level],incoming=seen,forwarded=len(out),
                              aggregation_windows=len(gate.windows))),flush=True)
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(b"{}")


if __name__=="__main__":
    from confluent_kafka import Producer,KafkaException
    gate=Gate()
    producer=Producer({"bootstrap.servers":"kafka-bulk:9092","acks":"all",
                       "enable.idempotence":True,"message.timeout.ms":1500,
                       "queue.buffering.max.kbytes":4096,"allow.auto.create.topics":False})
    server=HTTPServer(("0.0.0.0",8080),Handler)
    server.timeout=.5
    while True:
        server.handle_request()
        save("memory",{"ram":memory()})
        rows=gate.flush(time.time())
        if rows and (memory()>=.85 or load("metrics-policy").get("disk",0)>=.90):
            print("bulk rollups shed at hard limit",len(rows),flush=True)
            continue
        if rows:
            try:
                publish(producer,"metrics",rows)
                print("rollup records",len(rows),flush=True)
            except (BufferError,RuntimeError,KafkaException):
                print("bulk rollups lost",len(rows),flush=True)

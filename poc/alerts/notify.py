"""SQLite outbox and local receiver. Only the receiver writes a receipt."""
import datetime
import json
import re
import sqlite3
import sys
import time
from http.server import BaseHTTPRequestHandler,HTTPServer
from urllib.request import Request,urlopen


def connect(path="/data/alerts.db"):
    db=sqlite3.connect(path,timeout=5)
    db.execute("PRAGMA synchronous=FULL")
    db.execute("""CREATE TABLE IF NOT EXISTS events(
        seq INTEGER PRIMARY KEY, id TEXT UNIQUE, payload TEXT,
        created INTEGER, next_try INTEGER, attempts INTEGER DEFAULT 0, receipt INTEGER)""")
    return db


def enqueue(db,event,now):
    key=event["id"]
    if not re.fullmatch(r"[a-zA-Z0-9-]{1,180}",key) or event["severity"]!="P0":
        raise ValueError("invalid P0 event")
    with db:
        db.execute("DELETE FROM events WHERE receipt IS NOT NULL AND receipt<?",(now-48*3600,))
        if db.execute("SELECT 1 FROM events WHERE id=?",(key,)).fetchone():
            return
        if db.execute("SELECT count(*) FROM events").fetchone()[0]>=10000:
            raise RuntimeError("outbox full, leaving offset uncommitted")
        db.execute("INSERT INTO events(id,payload,created,next_try) VALUES(?,?,?,?)",
                   (key,json.dumps(event),now,now))


def accept(db,msg,now):
    with db:
        for alert in msg["alerts"]:
            labels=alert["labels"]
            key=labels["event_id"]
            if labels["severity"]!="P0":
                raise ValueError("unexpected severity")
            row=db.execute("SELECT payload,receipt FROM events WHERE id=?",(key,)).fetchone()
            if not row:
                raise ValueError("untracked delivery")
            if row[1] is None:
                db.execute("UPDATE events SET receipt=? WHERE id=?",(now,key))
                print("LOCAL RECEIPT",row[0],flush=True)


def post(alert):
    req=Request("http://alertmanager:9093/api/v2/alerts",json.dumps([alert]).encode(),
                {"Content-Type":"application/json"})
    try:
        with urlopen(req,timeout=2) as r:
            return r.status==200
    except OSError:
        return False


def iso(t):
    return datetime.datetime.fromtimestamp(t,datetime.timezone.utc).isoformat()


def send_one(db,now,submit=post):
    # Preserve per-rule order while allowing unrelated incidents through.
    row=db.execute("""SELECT id,payload,created,attempts FROM events
        WHERE receipt IS NULL AND next_try<=? AND seq IN
        (SELECT min(seq) FROM events WHERE receipt IS NULL
         GROUP BY json_extract(payload,'$.source'),json_extract(payload,'$.rule'))
        ORDER BY next_try,seq LIMIT 1""",(now,)).fetchone()
    if not row:
        return
    key,raw,created,attempts=row
    e=json.loads(raw)
    # Each transition is a separately identified, time-limited notification.
    data={"labels":{"alertname":"CheckoutTransition","severity":"P0","event_id":key,
                    "service":e["source"],"rule":e["rule"],"transition":e["transition"]},
          "annotations":{"summary":e["summary"],"source_unix_ns":e["unix_ns"]},
          "startsAt":iso(created),"endsAt":iso(now+120)}
    ok=submit(data)
    with db:
        db.execute("UPDATE events SET attempts=attempts+1,next_try=? WHERE id=?",
                   (now+(30 if ok else min(30,2**min(attempts,5))),key))
    print("submitted",key,"accepted_by_alertmanager",ok,flush=True)


def persist(db,consumer,msg,now):
    enqueue(db,json.loads(msg.value()),now)
    results=consumer.commit(message=msg,asynchronous=False)
    if any(r.error for r in results):
        raise RuntimeError("offset commit failure")


def dispatch(db):
    from confluent_kafka import Consumer,KafkaException
    consumer=Consumer({"bootstrap.servers":"kafka-critical:9092","group.id":"checkout-notify-v1",
        "auto.offset.reset":"earliest","isolation.level":"read_committed","enable.auto.commit":False,
        "enable.auto.offset.store":False,"allow.auto.create.topics":False})
    consumer.subscribe(["alert-notifications"])
    try:
        while True:
            send_one(db,int(time.time()))
            # Keep retrying existing events even if intake is at capacity.
            if db.execute("SELECT count(*) FROM events").fetchone()[0]>=10000:
                with db:
                    db.execute("DELETE FROM events WHERE receipt IS NOT NULL AND receipt<?",(int(time.time())-48*3600,))
                time.sleep(.25)
                continue
            msg=consumer.poll(.25)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            persist(db,consumer,msg,int(time.time()))
    finally:
        consumer.close()


class Receiver(BaseHTTPRequestHandler):
    timeout=3
    def do_POST(self):
        if self.path!="/notify":
            return self.send_error(404)
        size=int(self.headers.get("Content-Length","0"))
        if not 0<size<=65536:
            return self.send_error(413)
        try:
            accept(db,json.loads(self.rfile.read(size)),int(time.time()))
        except (TypeError,ValueError,KeyError):
            return self.send_error(400)
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.path!="/receipts":
            return self.send_error(404)
        rows=db.execute("SELECT id,attempts,receipt FROM events ORDER BY seq DESC LIMIT 20").fetchall()
        pending=db.execute("SELECT count(*) FROM events WHERE receipt IS NULL").fetchone()[0]
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(json.dumps({"pending":pending,"latest":[dict(id=i,attempts=a,receipt=t) for i,a,t in rows]}).encode())


if __name__=="__main__":
    db=connect()
    if sys.argv[1]=="receiver":
        HTTPServer(("0.0.0.0",8090),Receiver).serve_forever()
    else:
        dispatch(db)

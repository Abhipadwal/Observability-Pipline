"""Bounded local feedback for one worker per route."""
import collections
import json
import os
import shutil
import time
from pathlib import Path
from urllib.request import urlopen

ROOT=Path(os.getenv("FEEDBACK_DIR","/feedback"))
NAMES=["Green","Amber","Red","Emergency"]
SINKS={"metrics":"http://mimir:9009/ready","logs":"http://loki:3100/ready"}


def save(name,obj):
    tmp=ROOT/(name+".tmp")
    tmp.write_text(json.dumps(obj))
    tmp.replace(ROOT/name)


def load(name):
    try:
        return json.loads((ROOT/name).read_text())
    except (OSError,ValueError):
        return {}


class Writer:
    def __init__(self,kind):
        self.kind=kind
        self.events=collections.deque(maxlen=2000)
        self.lag=0
        self.last=time.time()

    def report(self,status=None):
        now=time.time()
        if status is not None:
            self.events.append((now,status not in (200,204)))
            if status in (200,204):
                self.last=now
        else:
            self.lag=0
        while self.events and self.events[0][0]<now-30:
            self.events.popleft()
        save(self.kind,dict(at=now,age=self.lag,last=self.last,
             rejects=sum(v for _,v in self.events)/max(1,len(self.events))))


def severity(disk,age,rejects,ram,stall):
    if disk>=.85 or age>=300 or ram>=.85 or stall>=15:
        return 3
    if disk>=.75 or age>=120 or rejects>=.05 or ram>=.75:
        return 2
    if disk>=.60 or age>=30 or rejects>=.01 or ram>=.65:
        return 1
    return 0


class Policy:
    def __init__(self):
        self.mode=0
        self.since=None
        self.down=None

    def step(self,now,disk,ram,info,ready,hold=120):
        stale=now-info.get("at",0)>15
        if ready:
            self.down=None
        elif self.down is None:
            self.down=now
        age=info.get("age",0)
        rejects=info.get("rejects",0)
        stall=max(now-self.down if self.down is not None else 0,
                  now-info.get("last",now) if age>0 else 0)
        new=max(severity(disk,age,rejects,ram,stall),2 if stale or not ready else 0)
        healthy=ready and not stale and disk<.55 and age<15 and rejects<.005 and ram<.60
        if new>self.mode:
            self.mode=new
            self.since=None
        elif not healthy:
            self.since=None
        elif self.mode:
            if self.since is None:
                self.since=now
            if now-self.since>=hold:
                self.mode-=1
                self.since=now
        return {"at":now,"mode":self.mode,"name":NAMES[self.mode],"age":age,
                "rejects":rejects,"ready":ready,"disk":disk,"ram":ram,"stale":stale}


def run():
    policies={s:Policy() for s in SINKS}
    boot=time.time()
    while True:
        start=time.monotonic()
        total,used,_=shutil.disk_usage(ROOT)
        ram=load("memory").get("ram",0)
        for signal,url in SINKS.items():
            try:
                with urlopen(url,timeout=1) as response:
                    ready=response.status==200
            except OSError:
                ready=False
            info=load(signal)
            # Allow a cold start before declaring the worker heartbeat lost.
            if time.time()-boot<15 and not info:
                continue
            result=policies[signal].step(time.time(),used/total,ram,info,ready)
            save(signal+"-policy",result)
            print(signal,json.dumps(result),flush=True)
        time.sleep(max(0,5-(time.monotonic()-start)))


if __name__=="__main__":
    run()

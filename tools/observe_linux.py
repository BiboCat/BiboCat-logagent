"""Read-only process counters for identical, disposable Linux fixtures."""
import json
import os
import tempfile
import time
from pathlib import Path
from recovery_linux import Case, stop, hit_ready, wait


def metrics(p):
    proc=Path("/proc")/str(p.pid)
    usage=(proc/"stat").read_text().split()
    peak=next(row for row in (proc/"status").read_text().splitlines() if row.startswith("VmHWM:"))
    return sum(map(int,usage[13:15])),len(list((proc/"fd").iterdir())),int(peak.split()[1])


def trial(base):
    c=Case(base,"observe",b"sample\n")
    with c.run(binary=os.environ["OLD_AGENT"]) as p:
        c.ack(p,0,7)
        stop(p)
    c.state.chmod(0o700)
    journal=next((c.state/"handoff").glob("*.json")).read_bytes()
    state=c.log.read_bytes()*3000
    records=c.out.read_bytes()*10000
    print("state/recorder bytes",len(state),len(records),"cpu ticks/s",os.sysconf("SC_CLK_TCK"))
    for label in ("OLD_AGENT","NEW_AGENT"):
        for i in range(2):
            c.log.write_bytes(state)
            c.out.write_bytes(records)
            c.path.write_bytes(b"sample\n")
            start=time.monotonic()
            with c.run(binary=os.environ[label]) as p:
                hit_ready(p)
                ready=time.monotonic()-start
                first=metrics(p)
                time.sleep(4)
                idle=metrics(p)
                start=time.monotonic()
                with c.path.open("ab") as f:
                    for _ in range(100):
                        f.write(b"logline\n"*100)
                        f.flush()
                def tail():
                    with c.log.open("rb") as f:
                        f.seek(-512,2)
                        return f.read().splitlines()[-1]
                wait(p,lambda:json.loads(tail())["offset"]==80007)
                rate=10000/(time.monotonic()-start)
                fds=[]
                for j in range(1,7):
                    c.path.rename(c.root/("old%d"%j))
                    c.path.write_bytes(b"next\n")
                    wait(p,lambda:json.loads(tail())["epoch"]==j and json.loads(tail())["offset"]==5)
                    fds.append(metrics(p)[1])
                end=metrics(p)
                stop(p)
                print(label,i,"ready_ms",round(ready*1000,1),"peak_KiB",first[2],end[2],
                      "idle_ticks",idle[0]-first[0],"lines/s",round(rate),"fds",idle[1],fds,flush=True)
            # Restore the same source inode and rebuild the journal from the same cursor.
            c.path.unlink()
            (c.root/"old1").rename(c.path)
            for obj in (c.state/"handoff").glob("*.json"):
                obj.write_bytes(journal)


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d:
        trial(Path(d))

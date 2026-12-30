"""Run in the repository root with python3 tools/recovery_linux.py (Linux)."""
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess as sp
import tempfile
import time
from contextlib import contextmanager


def instrument(root):
    # Only the temporary overlay binary has these blocking hooks.
    edits = {
        "source/logfile/logfile": [
            ("start := s.off", 'probe("empty");start := s.off'),
            ("newOff := start", 'probe("H16");newOff := start'),
            ("s.idleSince = time.Now()", 's.idleSince = time.Now(); if fi.Size()>s.off {probe("H17")}'),
            ("idle := s.idlePolls", 'probe("H15");idle := s.idlePolls'),
            ("window := s.maxChunk", 'window := s.maxChunk; if os.Getenv("SMALL")!=""{window=5}'),
            ("data, err := s.readCompleteLocked()", 'if s.off==8{probe("H14")};if s.off==3{if os.Getenv("HOOK")=="CANCEL"{s.mu.Unlock();println("HIT CANCEL");<-ctx.Done();return nil,ctx.Err()};probe("H19b")};data, err := s.readCompleteLocked()')],
        "pipeline/pipeline": [
            ("if p.testAfterStartEpoch != nil", 'probe("H18a");if p.testAfterStartEpoch != nil'),
            ("if p.testAfterResetTo != nil", 'probe("H18b");if p.testAfterResetTo != nil'),
            ("if err := p.deliverBatch", 'probe("H19a");if err := p.deliverBatch')],
        "sink/recorder/recorder": [
            ("for _, r := range batch {", 'for _, r := range batch {if os.Getenv("HOOK")=="H20"{if _,e:=s.f.Write([]byte("{\\"stream\\":"));e!=nil{panic(e)};probe("H20")}')],
        "source/multiline/boundary": [
            ("if err := durable.SyncDir(s.dir);", 'if os.Getenv("HOOK")=="DIRFAIL"{return fmt.Errorf("injected directory sync failure")};if err := durable.SyncDir(s.dir);')],
        "durable/lines": [
            ("br := bufio.NewReaderSize(f, scanBlock)", 'if os.Getenv("HOOK")=="EIO"{return fmt.Errorf("injected EIO")};br := bufio.NewReaderSize(f, scanBlock)')]
    }
    overlay = {}
    for name, changes in edits.items():
        path = Path("internal", name+".go").resolve()
        code = path.read_text()
        if '"os"' not in code:
            code = code.replace("import (", 'import (\n"os"', 1)
        for old, new in changes:
            assert old in code, old
            code = code.replace(old, new, 1)
        code += '''
func probe(id string){
 if os.Getenv("HOOK")!=id && !(id=="empty"&&os.Getenv("HOOK")=="H16"){return}
 println("HIT",id)
 var b [1]byte
 if _,e:=os.Stdin.Read(b[:]);e!=nil{panic(e)}
}
'''
        target = root/path.name
        target.write_text(code)
        overlay[str(path)] = str(target)
    spec = root/"overlay.json"
    spec.write_text(json.dumps({"Replace": overlay}))
    sp.run(["go","build","-overlay",spec,"-o",root/"probe","./cmd/logagent"],check=True)


def wait(p, fn, timeout=5):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        if fn():
            return
        assert p.poll() is None, (p.returncode,p.stderr.read())
        time.sleep(.01)
    raise AssertionError("condition not reached")


def hit(p, name):
    end = time.monotonic()+6
    log = []
    while time.monotonic()<end and select.select([p.stderr],[],[],max(0,end-time.monotonic()))[0]:
        line = p.stderr.readline()
        if not line:
            break
        if line.strip()==b"HIT "+name.encode():
            print("HIT",name,flush=True)
            return
        log.append(line)
    raise AssertionError((name,log))


def stop(p, kill=False):
    if kill:
        p.kill()
    else:
        p.terminate()
    assert p.wait(timeout=5)==(-9 if kill else 0),p.stderr.read()


def lines(path):
    if not path.exists():
        return []
    return [json.loads(b) for b in path.read_bytes().splitlines(keepends=True) if b.endswith(b"\n")]


class Case:
    def __init__(self, base, name, content, multi=False):
        self.root = base/name
        self.root.mkdir()
        self.path = self.root/"app"
        self.path.write_bytes(content)
        self.state = self.root/"state"
        self.log = self.state/"state.log"
        self.out = self.root/"sink.jsonl"
        self.cfg = self.root/"cfg"
        src = {"path":str(self.path)}
        if multi:
            src["multiline"]={"start_pattern":"^S","timeout_ms":70}
        self.conf = dict(instance_id="test",state_dir=str(self.state),sources=[src],
                         drain_window_ms=120,sink=dict(type="recorder",dir=str(self.root)))
        self.cfg.write_text(json.dumps(self.conf))
        self.bin = base/"agent"
        self.probe = base/"probe"

    @contextmanager
    def run(self, hook="", small=False, binary=None):
        exe = binary or (self.probe if hook or small else self.bin)
        p=sp.Popen([exe,"--config",self.cfg],stdin=sp.PIPE,stdout=sp.DEVNULL,stderr=sp.PIPE,
                   bufsize=0,env=dict(os.environ,HOOK=hook,SMALL="1" if small else ""))
        try:
            yield p
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
            p.stdin.close()
            p.stderr.close()

    def ack(self,p,epoch,offset):
        def done():
            rows=lines(self.log)
            return rows and (rows[-1]["epoch"],rows[-1]["offset"])==(epoch,offset)
        wait(p,done)

    def expect(self,expected):
        rows=lines(self.out)
        got=[(r["epoch"],r["offset"],r["data"]) for r in rows]
        assert got==expected,(got,expected)
        for r in rows:
            assert r["stream"]=="file://test@"+str(self.path)
            assert r["length"]==len(r["data"].encode())==r["width"]-1
        print(self.root.name,got,lines(self.log)[-1]["offset"],flush=True)

    def reject(self,code=1,check=False,env=None):
        args=[self.bin,"--config",self.cfg]+(["--check"] if check else [])
        r=sp.run(args,capture_output=True,timeout=3,env=env)
        assert r.returncode==code,(r.returncode,r.stderr)
        return r.stderr


def crashes(base, crash):
    tag="-kill" if crash else "-control"
    for hook in ("H14","H15"):
        c=Case(base,hook+tag,b"S1\ncont\n",True)
        c.conf["sources"][0]["multiline"]["timeout_ms"]=1000
        c.conf["drain_window_ms"]=50
        c.cfg.write_text(json.dumps(c.conf))
        with c.run(hook) as p:
            if hook=="H15":
                wait(p,lambda:list((c.state/"handoff").glob("*.json")))
                c.path.rename(c.root/"old")
                c.path.write_bytes(b"second\n")
            hit(p,hook)
            assert not lines(c.log) and not lines(c.out)
            if crash:
                stop(p,True)
            else:
                p.stdin.write(b"x"*32)
                c.ack(p, *((0,8) if hook=="H14" else (1,7)))
                stop(p)
        if crash:
            with c.run() as p:
                c.ack(p, *((0,8) if hook=="H14" else (1,7)))
                stop(p)
        c.expect([(0,0,"S1\ncont")]+([(1,0,"second")] if hook=="H15" else []))

    c=Case(base,"H16"+tag,b"")
    with c.run("H16") as p:
        hit(p,"empty")
        c.path.write_bytes(b"old\n")
        p.stdin.write(b"x")
        hit(p,"H16")
        c.path.write_bytes(b"new\nnext\n")
        if crash:
            stop(p,True)
        else:
            p.stdin.write(b"x"*32)
            c.ack(p,1,9)
            stop(p)
    if crash:
        with c.run() as p:
            c.ack(p,0,9)
            stop(p)
    epoch=0 if crash else 1
    c.expect([(epoch,0,"new"),(epoch,4,"next")])

    c=Case(base,"H17"+tag,b"one\n")
    with c.run("H17") as p:
        c.ack(p,0,4)
        old=c.path.rename(c.root/"old")
        with old.open("ab") as f:
            f.write(b"two")
        c.path.write_bytes(b"next\n")
        hit(p,"H17")
        if crash:
            stop(p,True)
        with old.open("ab") as f:
            f.write(b"\n")
        if not crash:
            p.stdin.write(b"x")
            c.ack(p,1,5)
            stop(p)
    if crash:
        with c.run() as p:
            c.ack(p,1,5)
            stop(p)
    c.expect([(0,0,"one"),(0,4,"two"),(1,0,"next")])

    for hook in ("H18a","H18b"):
        c=Case(base,hook+tag,b"original\n")
        with c.run() as p:
            c.ack(p,0,9)
            stop(p)
        c.path.write_bytes(b"b\n")
        with c.run(hook) as p:
            hit(p,hook)
            if crash:
                stop(p,True)
            else:
                p.stdin.write(b"x")
                c.ack(p,1,2)
                stop(p)
        if crash:
            with c.run() as p:
                c.ack(p,1,2)
                stop(p)
        snapshot=c.log.read_bytes()
        with c.run() as p:
            hit_ready(p)
            wait_alive(p,.4)
            stop(p)
        assert c.log.read_bytes()==snapshot
        c.expect([(0,0,"original"),(1,0,"b")])

    c=Case(base,"H19"+tag,b"S1\ncont\n",True)
    with c.run("H19a",True) as p:
        hit(p,"H19a")
        boundary=next((c.state/"multiline").glob("*.json"))
        saved=boundary.read_bytes()
        assert json.loads(saved)["keys"][0].endswith(":8")
        if crash:
            stop(p,True)
        else:
            p.stdin.write(b"x")
            c.ack(p,0,8)
            stop(p)
    if crash:
        with c.run("H19b",True) as p:
            hit(p,"H19b")
            wait_alive(p,.2)
            stop(p,True)
        assert boundary.read_bytes()==saved
    with c.path.open("ab") as f:
        f.write(b"late\nS2\n")
    with c.run() as p:
        c.ack(p,0,16)
        stop(p)
    c.expect([(0,0,"S1\ncont"),(0,8,"late"),(0,13,"S2")])

    c=Case(base,"H20"+tag,b"one\n")
    with c.run() as p:
        c.ack(p,0,4)
        stop(p)
    with c.path.open("ab") as f:
        f.write(b"two\n")
    if crash:
        with c.run("H20") as p:
            hit(p,"H20")
            assert c.out.read_bytes().endswith(b'{"stream":')
            assert b"lock" in c.reject()
            stop(p,True)
    with c.run() as p:
        c.ack(p,0,8)
        stop(p)
    c.expect([(0,0,"one"),(0,4,"two")])


def hit_ready(p):
    while select.select([p.stderr],[],[],3)[0]:
        msg=p.stderr.readline()
        if b"starting" in msg:
            return
        if not msg:
            break
    raise AssertionError("missing ready signal")


def wait_alive(p,duration):
    try:
        p.wait(timeout=duration)
    except sp.TimeoutExpired:
        return
    raise AssertionError(p.stderr.read())


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d:
        root=Path(d)
        sp.run(["go","build","-o",root/"agent","./cmd/logagent"],check=True)
        instrument(root)
        for crash in (True,False):
            crashes(root,crash)

"""Process acceptance. Optional OLD_AGENT points to an unmodified v0.2.2 executable."""
from recovery_linux import Case, instrument, hit, stop, wait, lines, hit_ready, wait_alive
from pathlib import Path
import json
import os
import tempfile
import subprocess as sp
import hashlib


def stamp(p):
    s=p.lstat()
    return (s.st_ino,s.st_mode,s.st_uid,p.read_bytes())


def crc(row):
    row["crc"]=""
    c=0xffffffff
    for b in json.dumps(row,separators=(",",":")).encode():
        c ^= b
        for _ in range(8):
            c=(c>>1) ^ (0x82f63b78 if c&1 else 0)
    row["crc"]="%08x"%(c^0xffffffff)
    return json.dumps(row,separators=(",",":")).encode()+b"\n"


def guard(base):
    c=Case(base,"F07-14",b"A"*65+b"\n",True)
    with c.run(binary=os.getenv("OLD_AGENT")) as p:
        c.ack(p,0,66)
        stop(p)
    c.state.chmod(0o700)
    raw=c.log.read_bytes()
    row=lines(c.log)[-1]
    assert crc(row)==raw
    hand=next((c.state/"handoff").glob("*.json"))
    tail=b'{"v":'
    for invalid in ("oops","null","{}",'{"dev":1,"ino":1,"off":-1}',
                    '{"dev":1,"ino":1,"off":2,"head_len":65,"head":"bad"}',
                    '{"dev":1,"ino":1,"off":2,"head_len":1,"head":""}'):
        c.log.write_bytes(crc(dict(row,cursor=invalid))+tail)
        before=stamp(c.log),stamp(hand)
        assert b"cursor" in c.reject()
        assert before==(stamp(c.log),stamp(hand))
    for bad in (b'{"v":2}\n',crc(dict(row,v=2)),b'not json\n',raw.replace(b'"offset":66',b'"offset":67')):
        for contents in (bad,raw+bad+raw+tail):
            c.log.write_bytes(contents)
            before=stamp(c.log),stamp(hand)
            err=c.reject()
            if b'"v":2' in bad:
                assert b"version" in err
            assert before==(stamp(c.log),stamp(hand))
    c.log.write_bytes(raw+tail)
    for obj in (hand,c.out):
        original=obj.read_bytes()
        obj.write_bytes(original+b"null\n")
        before=stamp(c.log),stamp(obj)
        c.reject()
        assert before==(stamp(c.log),stamp(obj))
        obj.write_bytes(original)
    with c.run("EIO") as p:
        assert p.wait(timeout=3)==1 and b"EIO" in p.stderr.read()
    assert c.log.read_bytes()==raw+tail
    cur=json.loads(row["cursor"])
    del cur["head_len"]
    c.log.write_bytes(crc(dict(row,cursor=json.dumps(cur)))+tail)
    with c.path.open("ab") as f:
        f.write(b"more\n")
    with c.run() as p:
        c.ack(p,0,71)
        stop(p)
    c.expect([(0,0,"A"*65),(0,66,"more")])
    assert tail+b"\n" not in c.log.read_bytes()
    print("F07-14 legacy cursor and combined faults passed")


def security(base):
    c=Case(base,"F20-24",b"S1\n",True)
    with c.run(binary=os.getenv("OLD_AGENT")) as p:
        c.ack(p,0,3)
        stop(p)
    c.state.chmod(0o700)
    with c.run() as p:
        hit_ready(p)
        before=stamp(c.log)
        assert b"lock" in c.reject()
        independent=Case(base,"independent",b"other\n")
        with independent.run() as q:
            independent.ack(q,0,6)
            stop(q)
        c.reject(0,True)
        assert stamp(c.log)==before
        with c.path.open("ab") as f:
            f.write(b"S2\n")
        c.ack(p,0,6)
        stop(p,True)
    c.expect([(0,0,"S1"),(0,3,"S2")])
    ident=hashlib.sha256(("file://test@"+str(c.path)).encode()).hexdigest()
    dlq=c.state/"dlq"/(ident+".jsonl")
    dlq.touch(mode=0o600)
    sentinel=c.root/"sentinel"
    sentinel.write_bytes(b"preserve")
    sentinel.chmod(0o600)
    c.root.chmod(0o755)
    for obj in (c.state/"agent.lock", c.out, next((c.state/"handoff").glob("*.json")),
                next((c.state/"multiline").glob("*.json")),dlq,c.log):
        obj.chmod(0o644)
        before=stamp(obj)
        c.reject()
        assert before==stamp(obj)
        obj.chmod(0o600)
        saved=obj.rename(c.root/"saved")
        for link in (obj.symlink_to,obj.hardlink_to):
            link(sentinel)
            before=stamp(sentinel)
            c.reject()
            assert before==stamp(sentinel)
            obj.unlink()
        obj.mkdir(mode=0o700)
        c.reject()
        obj.rmdir()
        saved.rename(obj)
    for obj in (c.state,c.state/"dlq",c.state/"handoff",c.state/"multiline"):
        obj.chmod(0o755)
        c.reject()
        assert obj.stat().st_mode&0o777==0o755
        obj.chmod(0o700)
    c.log.write_bytes(c.log.read_bytes()+b'{"v"')
    bnd=next((c.state/"multiline").glob("*.json"))
    bnd.write_bytes(bnd.read_bytes().replace(b'"crc":"',b'"crc":"f'))
    before=stamp(c.log),stamp(bnd)
    c.reject()
    assert before==(stamp(c.log),stamp(bnd))
    print("F19-24 lock, modes, types, aliases and multi-fault preservation passed")


def inputs(base):
    for kind in ("fifo","link","hard","dir"):
        c=Case(base,"F26-"+kind,b"ok\n")
        with c.run() as p:
            c.ack(p,0,3)
            before=stamp(c.log),stamp(c.out)
            c.path.rename(c.root/"old")
            if kind=="fifo":
                os.mkfifo(c.path)
            elif kind=="link":
                c.path.symlink_to(c.out)
            elif kind=="hard":
                c.path.hardlink_to(c.out)
            else:
                c.path.mkdir()
            assert p.wait(timeout=3)==1,p.stderr.read()
            assert before==(stamp(c.log),stamp(c.out))
        c.reject()
        c.reject(1,True)
    c=Case(base,"F25",b"")
    c.path.unlink()
    c.reject(0,True)
    assert not c.state.exists()
    for path in (c.out,c.log,c.state/"agent.lock"):
        c.conf["sources"][0]["path"]=str(path)
        c.cfg.write_text(json.dumps(c.conf))
        c.reject(1,True)
        c.reject()
        assert not c.state.exists() and not c.out.exists()
    c=Case(base,"F12",b"")
    c.path.unlink()
    c.reject(3)
    c.path.touch()
    os.mkfifo(c.root/"unrelated")
    with c.run() as p:
        wait(p,lambda:list((c.state/"handoff").glob("*.json")))
        c.path.write_bytes(b"saved\n")
        c.ack(p,0,6)
        stop(p)
    c.path.rename(c.root/"old")
    c.path.write_bytes(b"second\n")
    with c.run() as p:
        c.ack(p,1,7)
        stop(p)
    c.expect([(0,0,"saved"),(1,0,"second")])
    c=Case(base,"output-replace",b"start\n")
    with c.run() as p:
        c.ack(p,0,6)
        original=c.out.rename(c.root/"saved")
        c.out.symlink_to(original)
        before=stamp(original),stamp(c.log)
        with c.path.open("ab") as f:
            f.write(b"next\n")
        assert p.wait(timeout=3)==1
        assert before==(stamp(original),stamp(c.log))
    print("F25-28 passed")


def config(base):
    for key in ("drain_window_ms","timeout_ms"):
        for i,v in enumerate((None,-1,0,1.1,"1",1,9223372036854,9223372036855,10**25)):
            c=Case(base,key+str(i),b"line\n",True)
            obj=c.conf if key.startswith("drain") else c.conf["sources"][0]["multiline"]
            obj[key]=v
            c.cfg.write_text(json.dumps(c.conf))
            valid=type(v)==int and int(key=="timeout_ms")<=v<=9223372036854
            c.reject(0 if valid else 1,True)
            assert not c.state.exists()
            if valid:
                with c.run() as p:
                    c.ack(p,0,5)
                    stop(p)
            else:
                c.reject()
                assert not c.state.exists()
    print("F29-30 passed")


def boundaries(base):
    c=Case(base,"F19",b"S1\ncont\n",True)
    with c.run("DIRFAIL") as p:
        assert p.wait(timeout=4)==1 and b"directory sync failure" in p.stderr.read()
    assert not lines(c.log) and not lines(c.out)
    boundary=next((c.state/"multiline").glob("*.json"))
    old=stamp(boundary)
    with c.run("CANCEL",True) as p:
        hit(p,"CANCEL")
        p.terminate()
        assert p.wait(timeout=5)==0
    assert not lines(c.log) and not lines(c.out) and old==stamp(boundary)
    row=json.loads(boundary.read_bytes())
    row["keys"][0]=row["keys"][0].rsplit(":",1)[0]+":99"
    boundary.write_bytes(crc(row))
    before=stamp(boundary)
    assert b"unreachable" in c.reject()
    assert before==stamp(boundary) and not lines(c.log) and not lines(c.out)
    print("F19 unreachable, cancellation and directory sync passed")


def recovery(base):
    for i,data in enumerate((b"b\n",b"rewritte\n",b"a longer replacement\n")):
        c=Case(base,"F15-"+str(i),b"original\n")
        with c.run() as p:
            c.ack(p,0,9)
            stop(p)
        c.path.write_bytes(data)
        with c.run() as p:
            c.ack(p,1,len(data))
            stop(p)
        before=stamp(c.log)
        with c.run() as p:
            hit_ready(p)
            wait_alive(p,.5)
            stop(p)
        assert before==stamp(c.log)
        c.expect([(0,0,"original"),(1,0,data.decode().strip())])
    c=Case(base,"F18",b"S1\ncont\n",True)
    with c.run() as p:
        c.ack(p,0,8)
        stop(p)
    c.path.write_bytes(b"S2\nmore\nlast\n")
    with c.run() as p:
        c.ack(p,1,13)
        stop(p)
    c.expect([(0,0,"S1\ncont"),(1,0,"S2\nmore\nlast")])


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d:
        root=Path(d)
        sp.run(["go","build","-o",root/"agent","./cmd/logagent"],check=True)
        instrument(root)
        for test in (guard,security,inputs,config,recovery,boundaries):
            test(root)

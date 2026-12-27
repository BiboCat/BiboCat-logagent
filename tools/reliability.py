"""Linux integration checks for an unmodified release binary."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager

BIN = Path("bin/logagent").resolve()


@contextmanager
def fixture(kind):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        log = root / "app.log"
        log.touch()
        cfg = {"instance_id": "probe", "state_dir": str(root / "state"),
               "sources": [{"path": str(log)}],
               "sink": {"type": kind, "dir": str(root / "out")}}
        config = root / "config.json"
        config.write_text(json.dumps(cfg))
        yield root, log, [BIN, "--config", config]


def wait_until(condition, process):
    deadline = time.monotonic() + 10
    while not condition():
        if process.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"not ready: {process.poll()}")
        time.sleep(.01)


@contextmanager
def running(cmd, **kwargs):
    p = subprocess.Popen(cmd, **kwargs)
    try:
        yield p
    finally:
        if p.poll() is None:
            p.kill()
        p.wait()


def blocked_shutdown():
    with fixture("stdout") as (root, log, cmd):
        log.write_bytes(b"x" * 500000 + b"\n")
        read, write = os.pipe()
        try:
            import select
            with running(cmd, stdout=subprocess.PIPE, stderr=write) as p:
                assert select.select([p.stdout], [], [], 8)[0] and p.poll() is None
                # Reopen our end so O_NONBLOCK cannot affect the child's stderr.
                fill = os.open(f"/proc/self/fd/{write}", os.O_WRONLY | os.O_NONBLOCK)
                try:
                    for size in (4096, 1):
                        try:
                            while True:
                                os.write(fill, b"z" * size)
                        except BlockingIOError:
                            pass
                finally:
                    os.close(fill)
                assert fcntl.fcntl(read, fcntl.F_GETPIPE_SZ) > 0
                start = time.monotonic()
                p.terminate()
                assert p.wait(8) == 1
                elapsed = time.monotonic() - start
                assert 5 <= elapsed <= 5.5, elapsed
                print(f"F-02 blocked stderr: {elapsed:.3f}s")
            state = root / "state/state.log"
            assert not state.exists() or not state.read_bytes()
        finally:
            os.close(write)
            os.close(read)


def links():
    with fixture("file") as (root, log, cmd):
        log.write_text("one\n")
        state = root / "state/state.log"
        with running(cmd, stderr=subprocess.PIPE) as p:
            wait_until(lambda: state.exists() and state.stat().st_size > 0, p)
            before = state.read_bytes()
            os.link(log, root / "alias")
            with log.open("a") as out:
                out.write("two\n")
            assert p.wait(5) == 1, p.stderr.read()
            assert b"multiple hard links" in p.stderr.read()
            assert state.read_bytes() == before
            assert len(list((root / "out").glob("*/*.json"))) == 1
        assert subprocess.run(cmd + ["--check"], capture_output=True).returncode == 1
        (root / "alias").unlink()
        with running(cmd, stderr=subprocess.PIPE) as p:
            wait_until(lambda: state.read_bytes() != before, p)
            p.send_signal(signal.SIGINT)
            assert p.wait(5) == 0
        print("F-10 hard link rejected; resumed after unlink")


if __name__ == "__main__":
    for _ in range(5):
        links()
        blocked_shutdown()


"""Exercise a real agent under a cgroup memory cap on a Linux test host."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

BIN = Path("bin/logagent").resolve()


def run(size, kind):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        out = root / "out"
        state = root / "state"
        out.mkdir(mode=0o700)
        state.mkdir(mode=0o700)
        cfg = root / "config.json"
        cfg.write_text(json.dumps({"instance_id": "memory",
                                   "state_dir": str(state),
                                   "sources": [{"path": str(root / "absent")}],
                                   "sink": {"type": "recorder", "dir": str(out)}}))
        p = state / "state.log" if kind.startswith("state") else out / "sink.jsonl"
        with p.open("wb") as f:
            if kind == "valid":
                f.write(b'{"stream":"s","read_at":"2026-01-01T00:00:00Z","epoch":0,'
                        b'"offset":0,"length":0,"width":0,"data":"')
            chunk = b'a' * 65536
            for _ in range(size * 16):
                f.write(chunk)
            if kind == "valid":
                f.write(b'"}\n')
            elif kind.endswith("bad"):
                f.write(b"\n")
        os.chmod(p, 0o600)
        original = p.stat().st_size
        cmd = ["systemd-run", "--user", "--wait", "--pipe", "--collect",
               "-p", "MemoryMax=48M", "-p", "MemorySwapMax=0",
               str(BIN), "--config", str(cfg)]
        result = subprocess.run(cmd, capture_output=True, timeout=90)
        msg = result.stderr.decode(errors="replace")
        print(size, kind, result.returncode, p.stat().st_size, msg[-500:], flush=True)
        if kind.endswith("bad"):
            assert result.returncode == 1 and "byte 0" in msg
        else:
            assert result.returncode == 3, msg
        assert p.stat().st_size == (0 if kind.endswith("tail") else original)


if __name__ == "__main__":
    for size in (4, 16, 64):
        for case in ("state-tail", "recorder-tail", "valid", "state-bad", "recorder-bad"):
            run(size, case)


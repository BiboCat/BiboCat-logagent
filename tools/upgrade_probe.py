"""Run against two actual binaries without altering an installed service."""
import json
from pathlib import Path
import subprocess
import sys
from reliability import BIN, fixture, running, wait_until


def probe(old, kind, multiline):
    with fixture(kind) as (root, log, cmd):
        config = cmd[-1]
        cfg = json.loads(config.read_text())
        if multiline:
            cfg["sources"][0]["multiline"] = {"start_pattern": "^S", "timeout_ms": 100}
        cfg["max_line_bytes"] = 2097152
        config.write_text(json.dumps(cfg))
        state = root / "state/state.log"
        first = b"S1" + b"<" * 250000 + b"\n"
        if multiline:
            first += b" continuation\n"
        log.write_bytes(first)

        def collect(binary, expected):
            with running([binary, *cmd[1:]], stderr=subprocess.PIPE) as p:
                wait_until(lambda: state.exists() and state.stat().st_size and
                           state.read_bytes().endswith(b"\n") and
                           json.loads(state.read_bytes().splitlines()[-1])["offset"] == expected, p)
                p.terminate()
                assert p.wait(7) == 0, p.stderr.read()

        collect(old, len(first))
        before = state.read_bytes()
        cfg["max_line_bytes"] = 4096
        config.write_text(json.dumps(cfg))
        second = b"S2\n"
        with log.open("ab") as f:
            f.write(second)
        collect(BIN, len(first) + len(second))
        assert state.read_bytes().startswith(before)
        if kind == "recorder":
            rows = (root / "out/sink.jsonl").read_bytes().splitlines()
        else:
            rows = [file.read_bytes() for file in (root / "out").glob("*/*.json")]
        records = sorted((json.loads(row) for row in rows), key=lambda r: r["offset"])
        assert len(records) == 2, len(records)
        assert records[0]["stream"] == records[1]["stream"]
        assert records[0]["epoch"] == records[1]["epoch"]
        assert records[1]["offset"] == len(first)
        print(kind, "multiline", multiline, "preserved", len(first), "resumed", records[1]["offset"])


if __name__ == "__main__":
    old = Path(sys.argv[1]).resolve()
    for exe, version in ((old, "0.2.3"), (BIN, "0.2.4")):
        assert version in subprocess.check_output([exe, "--version"], text=True)
    for sink in ("recorder", "file"):
        for multi in (False, True):
            probe(old, sink, multi)


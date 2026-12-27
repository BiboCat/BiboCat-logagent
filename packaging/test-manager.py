"""Exercise packaged restart, signal and timeout settings with a temporary user unit."""
from pathlib import Path
import json
import os
import select
import subprocess
import tempfile
import time

def ctl(*args, check=True):
    return subprocess.run(["systemctl", "--user", *args], text=True,
                          stdout=subprocess.PIPE, stderr=None if check else subprocess.PIPE, check=check).stdout.strip()

def prop(key):
    return ctl("show", name, "-p", key, "--value")

def until(condition, timeout=12):
    end = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > end:
            raise RuntimeError(ctl("status", name, check=False))
        time.sleep(.1)

with tempfile.TemporaryDirectory(prefix="logagent-test-") as tmp:
    root = Path(tmp)
    name = root.name + ".service"
    subprocess.run(["dpkg-deb", "-x", "dist/logagent_0.2.4_amd64.deb", tmp], check=True)
    service = (root / "lib/systemd/system/logagent.service").read_text()
    # System-only identity and namespace controls are tested separately from restart policy.
    omit = ("User=", "Group=", "ProtectHome=", "ProtectSystem=", "ReadWritePaths=",
            "PrivateTmp=", "PrivateDevices=", "CapabilityBoundingSet=")
    service = "\n".join(line for line in service.splitlines() if not line.startswith(omit))
    service = service.replace("/usr/bin/logagent", str(root / "usr/bin/logagent"))
    service = service.replace("/etc/logagent/config.json", str(root / "config.json"))
    service = service.replace("/var/lib/logagent", str(root / "state"))
    cfg = root / "config.json"
    src = root / "app.log"
    src.write_text("first\n")
    state = root / "state/state.log"
    state.parent.mkdir(mode=0o700)
    conf = {"instance_id": "systemd-test", "state_dir": str(state.parent),
            "sources": [{"path": str(src)}], "sink": {"type": "file", "dir": str(root / "out")}}
    cfg.write_text(json.dumps(conf))
    unit = Path(os.environ["XDG_RUNTIME_DIR"]) / "systemd/user" / name
    unit.parent.mkdir(parents=True, exist_ok=True)
    with unit.open("x") as f:
        f.write(service + "\n")
    try:
        ctl("daemon-reload")
        ctl("start", name)
        until(lambda: state.exists() and state.stat().st_size > 0)
        print(ctl("show", name, "-p", "MainPID,Restart,TimeoutStopUSec,RestartUSec,StartLimitBurst"))
        pid = prop("MainPID")
        ctl("kill", "--kill-who=main", "--signal=SIGUSR1", name)
        time.sleep(.2)
        assert prop("MainPID") == pid
        ctl("stop", name)
        assert prop("ExecMainStatus") == "0" and prop("ActiveState") == "inactive"
        with src.open("a") as f:
            f.write("second\n")
        ctl("start", name)
        until(lambda: len(list((root / "out").glob("*/*.json"))) == 2)
        pid = prop("MainPID")
        ctl("kill", "--kill-who=main", "--signal=SIGKILL", name)
        until(lambda: prop("MainPID") not in ("0", pid) and prop("ActiveState") == "active")
        print("restarted", prop("NRestarts"), "new pid", prop("MainPID"))
        ctl("stop", name)
        ctl("reset-failed", name, check=False)
        cfg.write_text("null")
        ctl("start", name, check=False)
        until(lambda: prop("ActiveState") == "failed" and int(prop("NRestarts")) == 3, 25)
        journal = subprocess.check_output(["journalctl", "--user", "-u", name, "-n", "100", "--no-pager"], text=True)
        assert "Start request repeated too quickly" in journal, journal
        print("invalid config", prop("Result"), "rate limited after", prop("NRestarts"))
        ctl("reset-failed", name)
        cfg.write_text(json.dumps(conf))
        ctl("start", name)
        assert prop("ActiveState") == "active"
        ctl("stop", name)
        print("start, resume, restart, rate limit and recovery PASS")
        # A separate transient service lets us withhold stdout consumption.
        blocked = root.name + "-blocked.service"
        cfg.write_text(json.dumps({"instance_id": "pressure", "state_dir": str(root / "pressure"),
                                   "sources": [{"path": str(src)}], "sink": {"type": "stdout"}}))
        src.write_bytes(b"z" * 500000 + b"\n")
        child = subprocess.Popen(["systemd-run", "--user", "--pipe", "--wait", "--collect",
                                  "--unit", blocked, "-p", "TimeoutStopSec=12s",
                                  str(root / "usr/bin/logagent"), "--config", str(cfg)],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            assert select.select([child.stdout], [], [], 10)[0] and child.poll() is None
            start = time.monotonic()
            ctl("stop", blocked)
            elapsed = time.monotonic() - start
            status = child.wait(10)
            details = child.stderr.read().decode()
            print("blocked stop", status, elapsed, details)
            assert status == 1 and 5 <= elapsed < 6 and "status=1" in details
        finally:
            if child.poll() is None:
                ctl("stop", blocked, check=False)
                child.wait(15)
    finally:
        ctl("stop", name, check=False)
        ctl("reset-failed", name, check=False)
        unit.unlink()
        ctl("daemon-reload")

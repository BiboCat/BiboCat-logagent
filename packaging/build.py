"""Build standalone Linux archives and the Ubuntu amd64 package from make cross."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

os.umask(0o022)
version = sys.argv[1]
if not version or not all(s.isdigit() for s in version.split(".")):
    raise ValueError("expected a numeric release version")
here = Path("packaging")
dist = Path("dist")
dist.mkdir(exist_ok=True)


def copy(src, dst, mode=0o644):
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    dst.chmod(mode)


def sums(files, base):
    return "".join(f"{hashlib.sha256(f.read_bytes()).hexdigest()}  {f.relative_to(base)}\n"
                   for f in sorted(files))


def build_deb(work, binary):
    root = work / "deb"
    control = root / "DEBIAN"
    control.mkdir(parents=True)
    (control / "control").write_text(f"""Package: logagent
Version: {version}
Section: admin
Priority: optional
Architecture: amd64
Maintainer: logagent authors <logagent@localhost>
Depends: passwd, util-linux, coreutils
Description: Local single-stream Linux log collector
 Collects replayable log files with persisted progress and at-least-once delivery.
""")
    shared = (here / "lifecycle.sh").read_text().split("# ENTRY")[0]
    scripts = {
        "preinst": 'case "$1" in install|upgrade) preflight; stop_service ;; esac',
        "postinst": 'case "$1" in configure) configure ;; esac',
        "prerm": 'case "$1" in remove) stop_service; disable_service ;; upgrade) preflight; stop_service ;; esac',
        "postrm": 'if manager; then systemctl daemon-reload; fi',
    }
    for name, entry in scripts.items():
        script = control / name
        script.write_text(shared + "channel=deb\ncandidate=\n"
                          "example=/usr/share/logagent/config.json\n" + entry + "\n")
        script.chmod(0o755)
    copy(binary, root / "usr/bin/logagent", 0o755)
    copy(here / "logagent.service", root / "lib/systemd/system/logagent.service")
    copy(here / "config.json", root / "usr/share/logagent/config.json")
    copy("LICENSE", root / "usr/share/doc/logagent/copyright")
    copy("docs/deployment.md", root / "usr/share/doc/logagent/deployment.md")
    dest = dist / f"logagent_{version}_amd64.deb"
    subprocess.run(["dpkg-deb", "--root-owner-group", "--build", root, dest], check=True)
    return dest


products = []
manifest = []
with TemporaryDirectory() as tmp:
    work = Path(tmp)
    for arch in ("amd64", "arm64"):
        binary = Path(f"bin/logagent-linux-{arch}")
        folder = work / f"logagent-{version}-linux-{arch}"
        folder.mkdir()
        copy(binary, folder / "logagent", 0o755)
        for name in ("config.json", "logagent.service", "lifecycle.sh"):
            copy(here / name, folder / name, 0o755 if name.endswith(".sh") else 0o644)
        copy("LICENSE", folder / "LICENSE")
        copy("docs/deployment.md", folder / "deployment.md")
        (folder / "MANIFEST.sha256").write_text(sums(folder.iterdir(), folder))
        dest = dist / (folder.name + ".tar.gz")
        subprocess.run(["tar", "--owner=0", "--group=0", "-czf", dest,
                        "-C", work, folder.name], check=True)
        products.append(dest)
        manifest.append(dest.name + "\n" + "\n".join(sorted(f.name for f in folder.iterdir())))
    products.append(build_deb(work, Path("bin/logagent-linux-amd64")))
manifest.append(products[-1].name + "\n" + subprocess.check_output(["dpkg-deb", "-c", products[-1]], text=True))
(dist / "MANIFEST.txt").write_text("\n\n".join(manifest))
products.append(dist / "MANIFEST.txt")
(dist / "SHA256SUMS").write_text(sums(products, dist))

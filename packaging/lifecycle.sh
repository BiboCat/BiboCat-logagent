#!/bin/sh
set -eu
# Shared by dpkg maintainer scripts and the standalone tar installer.
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH
umask 077
state=/var/lib/logagent
meta=/var/lib/logagent-install
conf=/etc/logagent/config.json
unit=/lib/systemd/system/logagent.service
bin=/usr/bin/logagent

fail() { echo "logagent: $*" >&2; exit 1; }
exists() { [ -e "$1" ] || [ -L "$1" ]; }
manager() { [ -d /run/systemd/system ] && command -v systemctl >/dev/null; }
owned() {
    [ -d "$meta" ] && [ ! -L "$meta" ] &&
    [ "$(stat -c %u:%a "$meta")" = 0:700 ] &&
    [ -f "$meta/$channel" ] && [ ! -L "$meta/$channel" ]
}
check_account() {
    [ "$(id -u logagent)" != 0 ] && [ "$(id -gn logagent)" = logagent ] &&
    [ "$(getent passwd logagent | cut -d: -f6,7)" = "$state:/usr/sbin/nologin" ] &&
    [ "$(cat "$meta/$channel")" = "$(id -u logagent):$(id -g logagent)" ] ||
        fail "service identity changed"
}
preflight() {
    if exists "$meta"; then
        owned || fail "unmanaged or different installation: $meta"
        check_account
        [ ! -L "$state" ] && [ -d "$state" ] &&
        [ "$(stat -c %U:%G:%a "$state")" = logagent:logagent:700 ] ||
            fail "unsafe state directory $state"
        [ ! -L /etc/logagent ] && [ -d /etc/logagent ] &&
        [ "$(stat -c %U:%G:%a /etc/logagent)" = root:logagent:750 ] ||
            fail "unsafe configuration directory"
        [ -f "$conf" ] && [ ! -L "$conf" ] &&
        [ "$(stat -c %u:%h "$conf")" = 0:1 ] || fail "unsafe or missing $conf"
        for f in "$bin" "$unit"; do
            if exists "$f"; then
                [ -f "$f" ] && [ ! -L "$f" ] && [ "$(stat -c %u:%h "$f")" = 0:1 ] ||
                    fail "unsafe $f"
            fi
        done
        if [ -z "$candidate" ] && [ -x "$bin" ]; then candidate=$bin; fi
        if [ -n "$candidate" ]; then
            (cd "$state" && runuser -u logagent -- "$candidate" --check --config "$conf" >/dev/null)
        fi
    else
        if getent passwd logagent >/dev/null || getent group logagent >/dev/null; then
            fail "logagent user or group already exists"
        fi
        for f in "$bin" "$unit" "$state" /etc/logagent /etc/systemd/system/logagent.service; do
            if exists "$f"; then fail "unmanaged path $f"; fi
        done
    fi
}
configure() {
    if ! exists "$meta"; then
        useradd --system --user-group --home-dir "$state" --no-create-home --shell /usr/sbin/nologin logagent
        install -d -m 0700 -o root -g root "$meta"
        printf '%s:%s\n' "$(id -u logagent)" "$(id -g logagent)" > "$meta/$channel"
        install -d -m 0700 -o logagent -g logagent "$state"
        install -d -m 0750 -o root -g logagent /etc/logagent
        install -m 0640 -o root -g logagent "$example" "$conf"
    fi
    owned || fail "unexpected installation marker"
    check_account
    (cd "$state" && runuser -u logagent -- "$bin" --check --config "$conf" >/dev/null)
    if manager; then systemctl daemon-reload; fi
}
stop_service() {
    if manager && systemctl is-active --quiet logagent.service; then
        systemctl stop logagent.service
    fi
}
disable_service() {
    if manager; then systemctl disable logagent.service; fi
}
# ENTRY
[ "$(id -u)" = 0 ] || fail "run as root"
channel=tar
base=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
candidate=$base/logagent
example=$base/config.json
case "${1:-}" in
    install)
        (cd "$base" && sha256sum -c MANIFEST.sha256)
        "$candidate" --version
        preflight
        stop_service
        [ -d /lib/systemd/system ] || install -d /lib/systemd/system
        for f in "$bin.new" "$unit.new"; do
            if exists "$f"; then
                owned && [ -f "$f" ] && [ ! -L "$f" ] && [ "$(stat -c %u:%h "$f")" = 0:1 ] || fail "unexpected staging file $f"
            fi
        done
        install -m 0755 "$candidate" "$bin.new"
        install -m 0644 "$base/logagent.service" "$unit.new"
        mv -fT "$bin.new" "$bin"
        mv -fT "$unit.new" "$unit"
        configure
        ;;
    remove)
        owned || fail "not managed by the tar installer"
        check_account
        stop_service
        disable_service
        rm -f "$bin" "$unit"
        if manager; then systemctl daemon-reload; fi
        ;;
    *) fail "usage: sh lifecycle.sh install|remove" ;;
esac

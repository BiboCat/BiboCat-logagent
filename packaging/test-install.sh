#!/bin/sh
# Execute only inside a fresh disposable Docker container.
set -eu
test -f /.dockerenv
cd /tmp
tar xzf /artifacts/logagent-0.2.4-linux-amd64.tar.gz
base=/tmp/logagent-0.2.4-linux-amd64
channel=$1
install_agent() {
    case "$channel" in
        deb) dpkg -i /artifacts/logagent_0.2.4_amd64.deb ;;
        tar) sh "$base/lifecycle.sh" install ;;
    esac
}
remove_agent() {
    case "$channel" in
        deb) dpkg -r logagent ;;
        tar) sh "$base/lifecycle.sh" remove ;;
    esac
}
conf=/etc/logagent/config.json
state=/var/lib/logagent
unit=/lib/systemd/system/logagent.service
if [ "${2:-}" = conflict ]; then
    mkdir /etc/logagent
    echo preserve > "$conf"
    if install_agent; then exit 1; fi
    test "$(cat "$conf")" = preserve
    test ! -e /usr/bin/logagent
    echo "$channel conflict preserved"
    exit 0
fi
install_agent
# Minimal Rocky Linux images have sha256sum but may not include diffutils.
same_file() {
    expected=$(sha256sum "$1")
    actual=$(sha256sum "$2")
    echo "$expected"
    echo "$actual"
    test "${expected%% *}" = "${actual%% *}"
}
same_file "$base/logagent" /usr/bin/logagent
same_file "$base/logagent.service" "$unit"
test "$(stat -c %a:%U "$state")" = 700:logagent
test "$(stat -c %a:%U:%G "$conf")" = 640:root:logagent
test ! -e /etc/systemd/system/multi-user.target.wants/logagent.service
test ! -e "$state/state.log"
logagent --version
sed -i 's/logagent-local/probe/' "$conf"
sha256sum "$conf" > /tmp/user.sha
mkdir /var/log/logagent
src=/var/log/logagent/input.log
echo first > "$src"
run_agent() {
    runuser -u logagent -- /usr/bin/logagent --config "$conf" 2>/tmp/diagnostic &
    runner=$!
    for n in $(seq 1 150); do
        count=$(find "$state/out" -name '*.json' 2>/dev/null | wc -l)
        if [ "$count" = "$1" ] && [ -s "$state/state.log" ]; then break; fi
        sleep .05
    done
    if [ "$count" != "$1" ]; then cat /tmp/diagnostic; exit 1; fi
    child=$(cat "/proc/$runner/task/$runner/children")
    kill -USR1 $child
    sleep .1
    kill -TERM $child
    wait "$runner"
    grep -q sigusr1 /tmp/diagnostic
}
run_agent 1
sha256sum "$conf" "$state/state.log" "$src" "$state"/out/*/*.json > /tmp/saved.sha
install_agent
sha256sum -c /tmp/saved.sha
cp "$conf" /tmp/good.conf
for bad in null links mode; do
    case "$bad" in
        null) sed -i 's/"probe"/null/' "$conf" ;;
        links) ln "$src" "$src.link" ;;
        mode) chmod 0755 "$state/out" ;;
    esac
    if install_agent; then exit 1; fi
    case "$bad" in
        null) cat /tmp/good.conf > "$conf" ;;
        links) unlink "$src.link" ;;
        mode) chmod 0700 "$state/out" ;;
    esac
    sha256sum -c /tmp/saved.sha
done
# Interrupt after unpack, before configuration / restart. Repeat to recover.
if [ "$channel" = deb ]; then
    dpkg --unpack /artifacts/logagent_0.2.4_amd64.deb
    sha256sum -c /tmp/saved.sha
    dpkg --configure logagent
else
    install -m 0755 "$base/logagent" /usr/bin/logagent.new
    sha256sum -c /tmp/saved.sha
    install_agent
fi
chmod 755 "$state"
if install_agent; then exit 1; fi
chmod 700 "$state"
sha256sum -c /tmp/saved.sha
install_agent
remove_agent
test ! -e /usr/bin/logagent
test ! -e "$unit"
sha256sum -c /tmp/saved.sha
install_agent
sha256sum -c /tmp/saved.sha
echo second >> "$src"
run_agent 2
sha256sum -c /tmp/user.sha
echo "$channel install/reinstall/remove/resume PASS"

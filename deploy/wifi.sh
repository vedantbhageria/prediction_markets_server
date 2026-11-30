#!/bin/bash
# WeWorkWiFi as a backup behind the network cable. Run by a person, with sudo,
# at the server's own keyboard and screen:
#
#   sudo bash deploy/wifi.sh probe    # is it the sign-in server the laptop knows? sends no password
#   sudo bash deploy/wifi.sh try      # asks for the login, joins, and leaves again after 15 minutes...
#   sudo bash deploy/wifi.sh keep     # ...unless this is run; from then on it also starts at boot
#   sudo bash deploy/wifi.sh status
#   sudo bash deploy/wifi.sh off      # leave, and remove everything this wrote, the login too
#
# The cable stays first (its routes have the lower metric) and netplan is not
# touched. Wifi gets the cable's encrypted DNS, never the network's own. The
# login is kept in one file only root can read.
set -u
IF=wlp6s0
SSID=WeWorkWiFi
CONF=/etc/wpa_supplicant/wpa_supplicant-$IF.conf
PIN=/etc/wpa_supplicant/weworkwifi.pin          # sha256 of the sign-in server's certificate
NET=/etc/systemd/network/30-wifi-$IF.network
ME=$(readlink -f "$0")
# SHA-1 of the certificates the laptop's WeWorkWiFi profile trusts.
KNOWN="a1245a276436debafc67742b183752cd3d35a879 a5f98d01fbf6d5b64799b79db5be38c20eecbd88"

[ "$(id -u)" = 0 ] || { echo "run it with sudo" >&2; exit 1; }

hex() { printf '%s' "$1" | od -An -v -tx1 | tr -d ' \n'; }

stop_wifi() {
    systemctl stop "wpa_supplicant@$IF" 2>/dev/null
    ip link set "$IF" down 2>/dev/null
}

probe() {
    stop_wifi
    local dir; dir=$(mktemp -d) || exit 1
    cat > "$dir/conf" <<EOF
ctrl_interface=$dir/ctrl
country=IN
network={
    ssid="$SSID"
    key_mgmt=WPA-EAP
    eap=PEAP
    identity="anonymous"
    ca_cert="probe://"
}
EOF
    ip link set "$IF" up
    wpa_supplicant -i "$IF" -c "$dir/conf" -B -P "$dir/pid" >/dev/null || { rm -rf "$dir"; echo "wpa_supplicant did not start"; exit 1; }
    python3 - "$dir/ctrl/$IF" "$dir/me" "$PIN" $KNOWN <<'EOF'
import hashlib, os, re, socket, subprocess, sys, time
ctrl, mine, pin, known = sys.argv[1], sys.argv[2], sys.argv[3], set(sys.argv[4:])
for _ in range(50):
    if os.path.exists(ctrl):
        break
    time.sleep(0.1)
s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
s.bind(mine)
s.connect(ctrl)
s.settimeout(1)
s.send(b"ATTACH")
certs, end, seen = {}, time.time() + 60, 0
while time.time() < end and not (seen and time.time() > seen + 4):
    try:
        text = s.recv(65536).decode(errors="replace")
    except socket.timeout:
        continue
    m = re.search(r"CTRL-EVENT-EAP-PEER-CERT depth=(\d+) .*?cert=([0-9a-f]+)", text)
    if m:
        certs[int(m.group(1))], seen = bytes.fromhex(m.group(2)), time.time()
    elif "CTRL-EVENT-EAP" in text or "NOT-FOUND" in text or "ASSOC-REJECT" in text:
        print("  ", re.sub(r"^<\d>", "", text)[:150])
if not certs:
    sys.exit("No certificate seen: the network was not reached, or it wants a real user name first. Nothing was saved.")
match = False
for depth, der in sorted(certs.items()):
    sha1 = hashlib.sha1(der).hexdigest()
    ok = sha1 in known
    match = match or ok
    info = subprocess.run(["openssl", "x509", "-inform", "DER", "-noout", "-subject", "-enddate"],
                          input=der, capture_output=True).stdout.decode().replace("\n", "  ")
    print(f"depth {depth}: {info}\n   sha1 {sha1} {'<- the laptop trusts this one' if ok else ''}")
if not match or 0 not in certs:
    sys.exit("NOT the certificates the laptop knows. Do not type the login. Nothing was saved.")
with open(os.open(pin, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
    f.write(hashlib.sha256(certs[0]).hexdigest())
print("Same as the laptop's. Next: sudo bash deploy/wifi.sh try")
EOF
    local code=$?
    [ -s "$dir/pid" ] && kill "$(cat "$dir/pid")" 2>/dev/null
    sleep 1
    ip link set "$IF" down
    rm -rf "$dir"
    exit $code
}

write_files() {     # login id, password
    umask 077
    cat > "$CONF" <<EOF
country=IN
network={
    ssid="$SSID"
    key_mgmt=WPA-EAP
    eap=PEAP
    phase2="auth=MSCHAPV2"
    identity=$(hex "$1")
    password=$(hex "$2")
    ca_cert="hash://server/sha256/$(cat "$PIN")"
}
EOF
    umask 022
    cat > "$NET" <<EOF
# Written by deploy/wifi.sh: wifi behind the cable, on the cable's encrypted DNS.
[Match]
Name=$IF

[Link]
RequiredForOnline=no

[Network]
DHCP=ipv4
LinkLocalAddressing=ipv6
IPv6AcceptRA=no
DNS=8.8.8.8#dns.google
DNS=8.8.4.4#dns.google
DNS=1.1.1.1#cloudflare-dns.com
DNSOverTLS=yes

[DHCPv4]
UseDNS=false
UseDomains=false
RouteMetric=600
EOF
}

try() {
    [ -s "$PIN" ] || { echo "run probe first"; exit 1; }
    local id pw
    read -r -p "WeWork user id: " id < /dev/tty
    read -r -s -p "Password (not shown): " pw < /dev/tty; echo
    [ -n "$id" ] && [ -n "$pw" ] || { echo "nothing typed"; exit 1; }
    # The undo is set up before anything changes, and does not need this session.
    systemctl stop wifi-undo.timer 2>/dev/null
    systemd-run --quiet --unit=wifi-undo --on-active=15min /bin/bash "$ME" off || { echo "could not set the undo: stopped"; exit 1; }
    write_files "$id" "$pw"
    unset pw
    networkctl reload
    ip link set "$IF" up
    systemctl restart "wpa_supplicant@$IF"
    echo "joining..."
    local i addr=""
    for i in $(seq 1 45); do
        addr=$(ip -4 -br addr show "$IF" | awk '{print $3}')
        [ -n "$addr" ] && break
        sleep 1
    done
    status
    if [ -z "$addr" ]; then
        echo "No address in 45 seconds. Why:"
        journalctl -u "wpa_supplicant@$IF" --no-pager -n 30 -o cat | grep -iE "EAP|reject|fail|timeout|cert" | tail -8
        echo "To take it all off now: sudo bash deploy/wifi.sh off"
        exit 1
    fi
    echo "It leaves by itself in 15 minutes. To keep it: sudo bash deploy/wifi.sh keep"
}

status() {
    iw dev "$IF" link | grep -E "SSID|signal|bitrate|Not connected"
    ip -br addr show "$IF"
    ip route show default
    local a b; a=$(ip -4 -br addr show "$IF" | awk '{print $3}'); b=$(ip -4 -br addr show enp4s0 | awk '{print $3}')
    [ -n "$a" ] && [ "$(echo "$a" | cut -d. -f1-3)" = "$(echo "$b" | cut -d. -f1-3)" ] && echo "WARNING: wifi and cable are on the same addresses: turn wifi off"
    # By number, so no name is looked up.
    [ -n "$a" ] && curl -s -o /dev/null --max-time 10 --interface "$IF" -w "internet over wifi: %{http_code} (200 is good)\n" https://1.1.1.1/cdn-cgi/trace
    systemctl is-active --quiet wifi-undo.timer && echo "will be undone by itself (15 minutes after try)"
    return 0
}

keep() {
    ip -4 -br addr show "$IF" | grep -q / || { echo "wifi has no address: not kept"; exit 1; }
    systemctl stop wifi-undo.timer
    systemctl enable "wpa_supplicant@$IF" 2>/dev/null
    echo "kept, and on at boot"
}

off() {
    systemctl disable "wpa_supplicant@$IF" 2>/dev/null
    stop_wifi
    rm -f "$CONF" "$PIN" "$NET"
    networkctl reload
    systemctl stop wifi-undo.timer 2>/dev/null
    echo "wifi off; the cable is as it was"
}

case "${1:-}" in
    probe|try|keep|status|off) "$1" ;;
    *) sed -n '2,15p' "$ME"; exit 2 ;;
esac

#!/usr/bin/env python3
# Config comes from the environment (router_startup.sh exports SERVER_URL and
# SENSOR_API_KEY before launching this). Hardcoded values are fallbacks only.
import socket, struct, json, time, subprocess, os, threading

# === CONFIGURATION ===
SERVER_URL = os.environ.get("SERVER_URL", "https://listener.amps-ia.com/sensor")
API_KEY = os.environ.get("SENSOR_API_KEY", "")
SEND_INTERVAL = 10
BLE_STALL_TIMEOUT = int(os.environ.get("BLE_STALL_TIMEOUT", "300"))
FILTER_MACS = []
HOSTNAME = socket.gethostname()

BTPROTO_HCI = 1
SOL_HCI = 0
HCI_FILTER = 2

ESCORT_MFR_ID = 3862  # 0x0F16

MFR_NAMES = {
    76: 'Apple', 6: 'Microsoft', 224: 'Google',
    ESCORT_MFR_ID: 'Escort TD-BLE',
}

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

# === BLE-STALL WATCHDOG ===
def is_stalled(now, last_packet_time, timeout):
    # True once the BLE receive path has been silent for >= timeout seconds.
    return (now - last_packet_time) >= timeout


def stall_diagnostics(now, last_packet_time, packets_sent):
    # One-line breadcrumb emitted before a self-heal exit, so the unknown root
    # trigger leaves evidence in `logread -e ble_forwarder`.
    silence = int(now - last_packet_time)
    try:
        blesemd = subprocess.run(['pidof', 'blesemd'],
                                 capture_output=True, timeout=5).stdout.decode().strip()
    except Exception:
        blesemd = ''
    hci = 'yes' if os.path.exists('/sys/class/bluetooth/hci0') else 'no'
    return (f"BLE STALL: no packets for {silence}s; "
            f"blesemd={blesemd or 'none'}; hci0={hci}; "
            f"packets_sent={packets_sent}; exiting for supervisor reset")


def syslog(msg):
    # Mirror key events into the router syslog (visible via `logread -e ble_forwarder`)
    # without needing an rc.local change, then also print to stdout. Never raises.
    try:
        subprocess.run(['logger', '-t', 'ble_forwarder', msg],
                       capture_output=True, timeout=5)
    except Exception:
        pass
    log(msg)

# === SHARED STATUS ===
STATUS = {
    'hostname': HOSTNAME, 'ip': 'unknown',
    'internet': False, 'server_ok': False, 'api_ok': False, 'hci0_up': False, 'vpn': False,
    'packets_sent': 0, 'last_sent': 'never', 'updated': 'starting...',
}
STATUS_LOCK = threading.Lock()
DEVICES = {}  # mac -> {mfr_id, rssi, last_seen, sent_ok}

def update_status(**kw):
    with STATUS_LOCK:
        STATUS.update(kw)
        STATUS['updated'] = time.strftime('%Y-%m-%d %H:%M:%S')

def get_ip():
    try:
        r = subprocess.run(['curl', '-s', '--max-time', '5', 'ifconfig.me'],
                           capture_output=True, timeout=7)
        return r.stdout.decode().strip() or 'unknown'
    except:
        return 'unknown'

def get_wg_ip():
    # This router's address on the WG tunnel (e.g. 10.10.0.11), reported in
    # heartbeats so the server/BigQuery knows the name -> tunnel-IP mapping.
    try:
        r = subprocess.run(['ip', 'addr', 'show', 'wg0'],
                           capture_output=True, timeout=5)
        for line in r.stdout.decode().splitlines():
            line = line.strip()
            if line.startswith('inet '):
                return line.split()[1].split('/')[0]
    except:
        pass
    return ''

def check_internet():
    # Use curl to check connectivity - same method as get_ip
    try:
        r = subprocess.run(['curl', '-s', '--max-time', '5', '-o', '/dev/null',
                            '-w', '%{http_code}', 'http://connectivitycheck.gstatic.com/generate_204'],
                           capture_output=True, timeout=7)
        return r.stdout.decode().strip() == '204'
    except:
        return False

def check_server():
    try:
        health_url = SERVER_URL.split('/sensor')[0] + '/health'
        r = subprocess.run(['curl', '-s', '-o', '/dev/null', '-w', '%{http_code}',
                            '--max-time', '5', health_url],
                           capture_output=True, timeout=7)
        return r.stdout.decode().strip() == '200'
    except:
        return False

def check_vpn():
    # "Connected" = wg0 exists AND had a handshake in the last 5 min.
    # (interface up alone doesn't mean the tunnel is established; 300s
    # comfortably clears the keepalive/rekey cadence so a healthy idle
    # tunnel doesn't flap to DOWN, while a dead one shows within ~5 min)
    try:
        if not os.path.exists('/sys/class/net/wg0'):
            return False
        r = subprocess.run(['wg', 'show', 'wg0', 'latest-handshakes'],
                           capture_output=True, timeout=5)
        for line in r.stdout.decode().splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit() and int(parts[1]) > 0:
                if time.time() - int(parts[1]) < 300:
                    return True
        return False
    except:
        return False

# === STATUS WEB SERVER (raw sockets - zero stdlib dependencies) ===
def build_page():
    with STATUS_LOCK:
        s = dict(STATUS)
        devs = dict(DEVICES)

    def badge(ok, yes='OK', no='FAIL'):
        c = '#2ecc71' if ok else '#e74c3c'
        return f'<span style="background:{c};color:#fff;padding:2px 8px;border-radius:4px;font-weight:bold">{yes if ok else no}</span>'

    escort_count = sum(1 for d in devs.values() if d['mfr_id'] == ESCORT_MFR_ID)

    # Device rows - Escorts first, highlighted
    dev_rows = ''
    for mac, d in sorted(devs.items(), key=lambda x: (x[1]['mfr_id'] != ESCORT_MFR_ID, x[1]['last_seen']*-1)):
        is_escort = d['mfr_id'] == ESCORT_MFR_ID
        name = MFR_NAMES.get(d['mfr_id'], f'Unknown ({d["mfr_id"]})')
        age = int(time.time() - d['last_seen'])
        age_str = f'{age}s ago' if age < 60 else f'{age//60}m ago'
        sent = badge(d['sent_ok'], 'SENT', 'NO SEND')
        row_style = ' style="background:#1a2a1a"' if is_escort else ''
        escort_tag = ' <span style="color:#f39c12;font-size:.8em">★ ESCORT</span>' if is_escort else ''
        dev_rows += (
            f'<tr{row_style}>'
            f'<td style="color:#{"f39c12" if is_escort else "888"}">{mac}{escort_tag}</td>'
            f'<td>{name}</td>'
            f'<td>{d["rssi"]} dBm</td>'
            f'<td>{age_str}</td>'
            f'<td>{sent}</td>'
            '</tr>'
        )

    html = (
        '<!DOCTYPE html><html><head>'
        '<meta charset="utf-8"><meta http-equiv="refresh" content="10">'
        f'<title>{s["hostname"]} - BLE Status</title>'
        '<style>'
        'body{font-family:monospace;background:#111;color:#eee;padding:24px;margin:0}'
        'h1{color:#00d4ff;margin-bottom:2px}h2{color:#aaa;font-size:1em;margin:20px 0 8px}'
        '.sub{color:#555;margin:0 0 16px;font-size:.85em}'
        'table{border-collapse:collapse;width:100%;max-width:700px}'
        'td,th{padding:8px 12px;border-bottom:1px solid #222;text-align:left}'
        'th{color:#555;font-weight:normal;font-size:.85em}'
        'td:first-child{color:#888}'
        '.grid{display:grid;grid-template-columns:1fr 1fr;gap:8px;max-width:700px;margin-bottom:8px}'
        '.card{background:#1a1a1a;border-radius:6px;padding:12px 16px}'
        '.card-label{color:#555;font-size:.8em}'
        '.card-val{font-size:1.1em;margin-top:2px}'
        '</style></head><body>'
        f'<h1>{s["hostname"]}</h1>'
        f'<p class="sub">Updated: {s["updated"]} &mdash; refreshes every 10s</p>'
        '<div class="grid">'
        f'<div class="card"><div class="card-label">IP Address</div><div class="card-val">{s["ip"]}</div></div>'
        f'<div class="card"><div class="card-label">Internet</div><div class="card-val">{badge(s["internet"])}</div></div>'
        f'<div class="card"><div class="card-label">API Server</div><div class="card-val">{badge(s["server_ok"])}</div></div>'
        f'<div class="card"><div class="card-label">API Key</div><div class="card-val">{badge(s["api_ok"], "WORKING", "REJECTED")}</div></div>'
        f'<div class="card"><div class="card-label">Bluetooth</div><div class="card-val">{badge(s["hci0_up"], "UP", "DOWN")}</div></div>'
        f'<div class="card"><div class="card-label">VPN Tunnel</div><div class="card-val">{badge(s["vpn"], "CONNECTED", "DOWN")}</div></div>'
        f'<div class="card"><div class="card-label">Escort Sensors</div><div class="card-val" style="color:{"#f39c12" if escort_count > 0 else "#e74c3c"}">{escort_count} found</div></div>'
        f'<div class="card"><div class="card-label">Packets Sent</div><div class="card-val">{s["packets_sent"]}</div></div>'
        f'<div class="card"><div class="card-label">Last Sent</div><div class="card-val">{s["last_sent"]}</div></div>'
        '</div>'
        '<h2>BLE DEVICES IN RANGE</h2>'
        '<table><tr><th>MAC</th><th>Type</th><th>RSSI</th><th>Last Seen</th><th>Server</th></tr>'
        f'{dev_rows if dev_rows else "<tr><td colspan=5 style=color:#555>No devices seen yet...</td></tr>"}'
        '</table></body></html>'
    )
    return html

def run_web_server():
    try:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(('0.0.0.0', 8000))
        srv.listen(5)
        log("Web server listening on port 8000")
        while True:
            try:
                conn, _ = srv.accept()
                body = build_page().encode()
                resp = (f'HTTP/1.0 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {len(body)}\r\n\r\n').encode() + body
                conn.sendall(resp)
                conn.close()
            except Exception:
                pass
    except Exception as e:
        log(f"Web server error: {e}")

# === STATUS REFRESH ===
def status_refresh_loop():
    while True:
        try:
            inet = check_internet()
            srv = check_server()
            ip = get_ip()
            hci = os.path.exists('/sys/class/bluetooth/hci0')
            vpn = check_vpn()
            update_status(ip=ip, internet=inet, server_ok=srv, hci0_up=hci, vpn=vpn)
            log(f"Status: ip={ip} internet={inet} server={srv} hci0={hci} vpn={vpn}")
        except Exception as e:
            log(f"Status refresh error: {e}")
        time.sleep(60)

# === BLE ADVERTISEMENT PARSER ===
def parse_ad(data):
    result = {}
    i = 0
    while i < len(data):
        length = data[i]
        if length == 0 or i + 1 + length > len(data):
            break
        ad_type = data[i + 1]
        ad_data = data[i + 2:i + 1 + length]
        if ad_type == 0x09:
            try: result['name'] = ad_data.decode('utf-8')
            except: pass
        elif ad_type == 0x08:
            try: result['short_name'] = ad_data.decode('utf-8')
            except: pass
        elif ad_type == 0x19 and len(ad_data) >= 2:
            # SIG Appearance category (uint16 LE) - device-type hint
            result['appearance'] = struct.unpack('<H', ad_data[:2])[0]
        elif ad_type == 0xFF:
            result['manufacturer_data'] = ad_data.hex()
            if len(ad_data) >= 2:
                result['mfr_id'] = struct.unpack('<H', ad_data[:2])[0]
                result['mfr_payload'] = ad_data[2:].hex()
        i += length + 1
    return result

def send_to_server(data):
    try:
        r = subprocess.run(
            ['curl', '-s', '-o', '/dev/null', '-w', '%{http_code}',
             '-X', 'POST', SERVER_URL,
             '-H', 'Content-Type: application/json',
             '-H', f'X-API-Key: {API_KEY}',
             '-d', json.dumps(data)],
            timeout=5, capture_output=True)
        code = r.stdout.decode().strip()
        log(f"Server response: {code} for {data.get('mac','?')}")
        ok = code.startswith('2')
        if data.get('mac') != '00:00:00:00:00:00':
            update_status(api_ok=ok)
        return ok
    except Exception as e:
        log(f"Send error: {e}")
        return False

# === MAIN BLE LOOP ===
def main():
    threading.Thread(target=run_web_server, daemon=True).start()
    threading.Thread(target=status_refresh_loop, daemon=True).start()
    log(f"Starting BLE forwarder on {HOSTNAME}")
    log(f"hci0 exists: {os.path.exists('/sys/class/bluetooth/hci0')}")
    log(f"blesemd running: {bool(subprocess.run(['pidof','blesemd'], capture_output=True).stdout.strip())}")

    log("Opening HCI socket...")
    try:
        sock = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_RAW, BTPROTO_HCI)
        sock.bind((0,))
        log("HCI socket opened and bound")
    except Exception as e:
        log(f"FAILED to open HCI socket: {e}")
        raise

    flt = struct.pack('IIIh2x', 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF, 0)
    sock.setsockopt(SOL_HCI, HCI_FILTER, flt)

    log("Killing blesemd to free HCI socket...")
    subprocess.run(['killall', 'blesemd'], capture_output=True)
    time.sleep(1)

    log("Enabling LE scan...")
    try:
        sock.send(struct.pack('<BHB BB', 0x01, 0x200C, 2, 0x01, 0x00))
        log("LE scan enabled - listening for BLE advertisements...")
    except Exception as e:
        log(f"FAILED to enable LE scan: {e}")
        raise

    last_send = {}
    last_heartbeat = 0
    packets_sent = 0
    consecutive_errors = 0
    last_packet_time = time.time()  # BLE-stall watchdog: time of last valid adv report

    while True:
        try:
            now = time.time()

            if len(last_send) > 50:
                cutoff = now - 300
                last_send = {k: v for k, v in last_send.items() if v > cutoff}

            if now - last_heartbeat > 300:
                log("Sending heartbeat...")
                send_to_server({
                    'mac': '00:00:00:00:00:00', 'hostname': HOSTNAME,
                    'timestamp': int(now), 'manufacturer_data': '0000',
                    'mfr_id': 0, 'mfr_payload': 'heartbeat',
                    'devices_seen': len(last_send),
                    'wg_ip': get_wg_ip(),
                })
                last_heartbeat = now

            sock.settimeout(10)
            data = sock.recv(1024)

            if len(data) < 14: continue
            if data[0] != 0x04 or data[1] != 0x3E or data[3] != 0x02: continue

            last_packet_time = now  # BLE receive path alive — refresh stall watchdog

            addr = ':'.join(f'{b:02X}' for b in reversed(data[7:13]))
            addr_type = data[6]  # 0=public, 1=random (BT Core LE Adv Report)
            ad_len = min(data[13], len(data) - 15)
            if ad_len < 0: continue
            ad_data = data[14:14 + ad_len]
            rssi_raw = data[14 + ad_len] if 14 + ad_len < len(data) else 0
            rssi = rssi_raw - 256 if rssi_raw > 127 else rssi_raw

            if FILTER_MACS and addr not in FILTER_MACS: continue

            parsed = parse_ad(ad_data)
            if 'manufacturer_data' not in parsed: continue

            mfr_id = parsed.get('mfr_id', 0)

            # Update device list (all devices, not just unsent)
            with STATUS_LOCK:
                if addr not in DEVICES:
                    DEVICES[addr] = {'mfr_id': mfr_id, 'rssi': rssi, 'last_seen': now, 'sent_ok': False}
                else:
                    DEVICES[addr]['rssi'] = rssi
                    DEVICES[addr]['last_seen'] = now

            if addr in last_send and now - last_send[addr] < SEND_INTERVAL: continue

            log(f"BLE packet: {addr} rssi={rssi} mfr_id={mfr_id} payload={parsed.get('mfr_payload','?')}")

            payload = {
                'mac': addr, 'rssi': rssi, 'timestamp': int(now),
                'addr_type': addr_type,
                'hostname': HOSTNAME, 'raw_ad': ad_data.hex(), **parsed
            }

            ok = send_to_server(payload)
            if ok:
                last_send[addr] = now
                packets_sent += 1
                with STATUS_LOCK:
                    if addr in DEVICES:
                        DEVICES[addr]['sent_ok'] = True
                update_status(
                    packets_sent=packets_sent,
                    last_sent=time.strftime('%Y-%m-%d %H:%M:%S'),
                )

        except KeyboardInterrupt:
            break
        except socket.timeout:
            log("No BLE packets in last 10s")
            consecutive_errors = 0
            if is_stalled(time.time(), last_packet_time, BLE_STALL_TIMEOUT):
                syslog(stall_diagnostics(time.time(), last_packet_time, packets_sent))
                import sys
                sys.exit(1)
            continue
        except Exception as e:
            log(f"Error: {e}")
            consecutive_errors += 1
            if consecutive_errors >= 10:
                log("Too many errors, exiting for crash recovery")
                import sys
                sys.exit(1)
            time.sleep(1)
        else:
            consecutive_errors = 0

    try:
        sock.send(struct.pack('<BHB BB', 0x01, 0x200C, 2, 0x00, 0x00))
    except Exception:
        pass
    sock.close()

if __name__ == '__main__':
    main()

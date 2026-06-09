#!/usr/bin/env python3
"""Starlink telemetry collector.

Queries the Starlink dish (192.168.100.1:9200) and router (192.168.1.1:9000)
gRPC APIs via a `grpcurl` binary, extracts a relevant subset, and POSTs it to
the listener's /starlink endpoint (SERVER_URL). This is a DIFFERENT endpoint
from the BLE forwarder's /sensor - distinct request model and Pub/Sub topic
server-side - so the two must not share a URL. Launched by
deploy/router_startup.sh; also runnable manually on the RUTX11 for debugging.

Usage (on the router, grpcurl already downloaded to /tmp):
    SENSOR_API_KEY='sk_live_...' python3 starlink_telemetry.py            # send once
    SENSOR_API_KEY='sk_live_...' python3 starlink_telemetry.py --print    # don't send, just dump
    SENSOR_API_KEY='sk_live_...' python3 starlink_telemetry.py --loop 300 # every 5 min
    SENSOR_API_KEY='sk_live_...' python3 starlink_telemetry.py --speedtest # force a speedtest now

Speedtests are ACTIVE (they push real data) so they are gated: a test only
runs when the dish reports it is NOT bandwidth-restricted (i.e. early in the
month before the data cap throttles the line) AND at least 24h have passed
since the last run. `--print` never triggers one; `--speedtest` overrides both
gates for a manual diagnostic. State is persisted so the once-per-day limit
survives reboots.

The API key is read from the SENSOR_API_KEY env var on purpose - no live
credentials are committed to the repo.
"""
import json
import os
import socket
import subprocess
import sys
import time

# === CONFIG ===
SERVER_URL = os.environ.get("SERVER_URL", "https://listener.amps-ia.com/starlink")
API_KEY = os.environ.get("SENSOR_API_KEY", "")
GRPCURL = os.environ.get("GRPCURL", "/tmp/grpcurl")
DISH = os.environ.get("STARLINK_DISH", "192.168.100.1:9200")
ROUTER = os.environ.get("STARLINK_ROUTER", "192.168.1.1:9000")
HOSTNAME = socket.gethostname()
SCHEMA_VERSION = 2

# carrier-grade NAT range (RFC 6598) - a WAN IP here means no public IPv4
CGNAT_NET = "100."  # 100.64.0.0/10; crude prefix check is fine for a flag

# --- speedtest gating ---
# Max one active speedtest per day; persisted so a reboot can't reset the clock.
SPEEDTEST_MIN_INTERVAL_S = int(os.environ.get("SPEEDTEST_MIN_INTERVAL_S", 86400))
STATE_FILE = os.environ.get("STARLINK_STATE_FILE", "/etc/starlink_telemetry.state")
# Hard bound on per-send history samples regardless of firmware ring size
# (current fw rings ~900s; older fw rings 12h). Worst-case payload ~40 KB.
MAX_HISTORY_SAMPLES = int(os.environ.get("MAX_HISTORY_SAMPLES", 900))
# Restricted-reason values that mean "line is NOT throttled" -> safe to test.
# Anything else (e.g. OVERAGE_LIMIT) is treated as throttled. NOTE: confirm the
# exact unthrottled value on a fresh-month dish and add it here if different.
UNRESTRICTED_REASONS = {None, "", "OKAY", "NO_LIMIT", "UNRESTRICTED",
                        "BANDWIDTH_RESTRICTED_REASON_NONE"}

# Per-client raw fields dropped at the edge before forwarding. Everything else is
# sent near-raw and parsed/typed by amps-sensor-service, which also joins each
# MAC against the device registry. We drop only what's useless to us AND either
# higher-sensitivity or pure router internals:
#   captiveClientId  - opaque per-device fingerprint (no captive portal in use)
#   ipv6Addresses    - globally-routable, low analytic value, higher sensitivity
#                      than the LAN view we keep
#   fqcodelInfo / swqChecks / steerState / clientId / hopsFromController
#                    - queue/mesh internals with no analytic use
# Kept on purpose: macAddress, ipAddress, name, rxStats/txStats, signalStrength,
# snr, iface, dhcp* - device identity + connectivity health the service needs.
CLIENT_DROP_KEYS = {
    "captiveClientId",
    "ipv6Addresses",
    "fqcodelInfo",
    "swqChecks",
    "steerState",
    "clientId",
    "hopsFromController",
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def grpc_call(target, body):
    """Return parsed JSON from a Device/Handle gRPC call, or None on failure."""
    try:
        r = subprocess.run(
            [GRPCURL, "-plaintext", "-max-time", "10", "-d", body,
             target, "SpaceX.API.Device.Device/Handle"],
            capture_output=True, timeout=15)
        if r.returncode != 0:
            log(f"grpc {target} rc={r.returncode}: {r.stderr.decode().strip()[:120]}")
            return None
        return json.loads(r.stdout.decode())
    except Exception as e:
        log(f"grpc {target} error: {e}")
        return None


def get_wg_ip():
    try:
        r = subprocess.run(["ip", "addr", "show", "wg0"], capture_output=True, timeout=5)
        for line in r.stdout.decode().splitlines():
            line = line.strip()
            if line.startswith("inet "):
                return line.split()[1].split("/")[0]
    except Exception:
        pass
    return ""


def true_alerts(alerts):
    """Flatten an alerts dict to a list of the alert names that are set true."""
    if not isinstance(alerts, dict):
        return []
    return [k for k, v in alerts.items() if v is True]


def slice_ring(arr, current, last_counter, cap):
    """Chronologically unwrap the new samples from a dish ring-buffer array.

    The dish stores the sample for counter ``i`` at index ``i % len(arr)``;
    ``current`` is a monotonically increasing per-second counter. Returns
    ``(samples, gap_s)``: at most ``cap`` samples for counters
    ``[current - take, current)`` (newest sample is ``current - 1``), plus
    the count of seconds that elapsed since ``last_counter`` but are no longer
    recoverable (older than the ring, or dropped by the cap). First run and
    counter reset (dish reboot makes ``last_counter > current``) both fall
    back to the full available ring with gap 0.
    """
    n = len(arr or [])
    if n == 0 or not isinstance(current, int) or current <= 0:
        return [], 0
    # None, 0, or a value ahead of current (dish reboot) -> treat as first run
    known_last = isinstance(last_counter, int) and 0 < last_counter <= current
    span = (current - last_counter) if known_last else n
    take = min(span, n, cap)
    samples = [arr[i % n] for i in range(current - take, current)]
    gap = (span - take) if known_last else 0
    return samples, gap


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(state):
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(state, f)
    except Exception as e:
        log(f"state save failed ({STATE_FILE}): {e}")


def is_throttled(dish):
    """True if the dish reports a bandwidth restriction in either direction."""
    if not dish:
        return True  # unknown link state -> be conservative, don't test
    dl = dish.get("dl_restricted_reason")
    ul = dish.get("ul_restricted_reason")
    return dl not in UNRESTRICTED_REASONS or ul not in UNRESTRICTED_REASONS


def speedtest_due(state):
    last = state.get("last_speedtest_ts", 0)
    return (time.time() - last) >= SPEEDTEST_MIN_INTERVAL_S


def _walk_numbers(obj, key_substrings):
    """Recursively pull numeric values whose key contains any of the substrings.

    The speedtest-status response shape isn't pinned down yet, so this scrapes
    the likely metrics (download/upload/latency) wherever they sit. Refine into
    explicit field access once we've seen a real GetSpeedtestStatus response.
    """
    found = {}

    def rec(o):
        if isinstance(o, dict):
            for k, v in o.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    if any(s in k.lower() for s in key_substrings):
                        found[k] = v
                rec(v)
        elif isinstance(o, list):
            for v in o:
                rec(v)

    rec(obj)
    return found


def run_speedtest():
    """Kick off start_speedtest then poll get_speedtest_status to completion.

    Returns the final status response (parsed JSON) or None on failure.
    """
    log("speedtest: starting (start_speedtest)")
    if grpc_call(DISH, '{"start_speedtest":{}}') is None:
        log("speedtest: start_speedtest call failed (continuing to poll anyway)")
    last = None
    for _ in range(12):  # ~12 * 8s ≈ 96s ceiling
        time.sleep(8)
        resp = grpc_call(DISH, '{"get_speedtest_status":{}}')
        if not resp:
            continue
        last = resp
        nums = _walk_numbers(resp, ("download", "upload"))
        # completion heuristic: a non-zero download metric has appeared
        if any(v for k, v in nums.items() if "download" in k.lower()):
            log(f"speedtest: complete -> {nums}")
            break
    return last


def evaluate_speedtest(dish, execute, force):
    """Decide whether to run a speedtest, run it if allowed, return a status block.

    `execute` False = dry run (never triggers a real test, just reports the
    decision). `force` overrides both gates (manual --speedtest).
    """
    state = load_state()
    throttled = is_throttled(dish)
    due = speedtest_due(state)
    want = force or (not throttled and due)

    block = {
        "throttled": throttled,
        "due": due,
        "min_interval_s": SPEEDTEST_MIN_INTERVAL_S,
        "last_run_ts": state.get("last_speedtest_ts", 0),
    }

    if not (want and execute):
        block["ran"] = False
        if not execute:
            block["reason"] = "dry_run"
        elif throttled and not force:
            block["reason"] = "throttled"
        elif not due and not force:
            block["reason"] = "not_due"
        else:
            block["reason"] = "skipped"
        return block

    resp = run_speedtest()
    # Record the attempt regardless of outcome so a failure can't retry all day.
    state["last_speedtest_ts"] = int(time.time())
    save_state(state)

    block["ran"] = True
    block["trigger"] = "forced" if force else "unthrottled+due"
    block["metrics"] = _walk_numbers(resp or {}, ("download", "upload", "latency"))
    block["raw"] = resp
    return block


def collect_dish():
    """Link health, GPS, obstruction, throttle, firmware - from the dish."""
    st = grpc_call(DISH, '{"get_status":{}}')
    if not st:
        return None
    d = st.get("dishGetStatus", {})
    info = d.get("deviceInfo", {})
    obstruct = d.get("obstructionStats", {})
    gps = d.get("gpsStats", {})

    out = {
        "id": info.get("id"),
        "hardware": info.get("hardwareVersion"),
        "software": info.get("softwareVersion"),
        "country": info.get("countryCode"),
        "bootcount": info.get("bootcount"),
        "uptime_s": _int(d.get("deviceState", {}).get("uptimeS")),
        "class_of_service": d.get("classOfService"),
        "mobility_class": d.get("mobilityClass"),
        # link quality
        "pop_ping_latency_ms": _round(d.get("popPingLatencyMs")),
        "downlink_bps": _round(d.get("downlinkThroughputBps")),
        "uplink_bps": _round(d.get("uplinkThroughputBps")),
        "snr_above_noise_floor": d.get("isSnrAboveNoiseFloor"),
        # obstruction
        "obstruction_fraction": _round(obstruct.get("fractionObstructed"), 6),
        "obstruction_valid_s": obstruct.get("validS"),
        # gps
        "gps_valid": gps.get("gpsValid"),
        "gps_sats": gps.get("gpsSats"),
        # alignment
        "boresight_azimuth_deg": _round(d.get("boresightAzimuthDeg")),
        "boresight_elevation_deg": _round(d.get("boresightElevationDeg")),
        # warnings
        "dl_restricted_reason": d.get("dlBandwidthRestrictedReason"),
        "ul_restricted_reason": d.get("ulBandwidthRestrictedReason"),
        "alerts": true_alerts(d.get("alerts")),
        "ready": all(d.get("readyStates", {}).get(k) for k in
                     ("scp", "l1l2", "xphy", "aap", "rf")) if d.get("readyStates") else None,
    }

    # best-effort actual coordinates (may be disabled on the account)
    loc = grpc_call(DISH, '{"get_location":{}}')
    if loc:
        ll = loc.get("getLocation", {}).get("lla", {})
        if ll.get("lat") is not None:
            out["lat"] = _round(ll.get("lat"), 6)
            out["lon"] = _round(ll.get("lon"), 6)
            out["alt_m"] = _round(ll.get("alt"))
    return out


def collect_router():
    """WAN/CGNAT, drop rate, and per-client inventory + bandwidth - from the router."""
    st = grpc_call(ROUTER, '{"get_status":{}}')
    if not st:
        return None, []
    w = st.get("wifiGetStatus", {})
    info = w.get("deviceInfo", {})
    wan = w.get("ipv4WanAddress", "")
    wan_ip = wan.split("/")[0] if wan else ""

    router = {
        "id": info.get("id"),
        "hardware": info.get("hardwareVersion"),
        "software": info.get("softwareVersion"),
        "bootcount": info.get("bootcount"),
        "uptime_s": _int(w.get("deviceState", {}).get("uptimeS")),
        "wan_ipv4": wan_ip,
        "cgnat": wan_ip.startswith(CGNAT_NET) if wan_ip else None,
        "ping_latency_ms": _round(w.get("pingLatencyMs")),
        "pop_ping_latency_ms": _round(w.get("popPingLatencyMs")),
        "dish_ping_latency_ms": _round(w.get("dishPingLatencyMs")),
        "pop_ping_drop_5m": _round(w.get("popPingDropRate5m"), 4),
        "sw_update_state": w.get("softwareUpdateStats", {}).get("state"),
        "alerts": true_alerts(w.get("alerts")),
    }

    clients = []
    for c in w.get("clients", []):
        if c.get("role") == "CONTROLLER":
            continue  # the router itself
        # Forward each client near-raw (minus CLIENT_DROP_KEYS). Field selection,
        # type normalization (e.g. "65087" -> int, 1.66e-11 -> 0), and the MAC ->
        # device-registry join all happen server-side in amps-sensor-service.
        clients.append({k: v for k, v in c.items() if k not in CLIENT_DROP_KEYS})
    return router, clients


HISTORY_FIELDS = {
    "downlink_bps": "downlinkThroughputBps",
    "uplink_bps": "uplinkThroughputBps",
    "latency_ms": "popPingLatencyMs",
    "drop_rate": "popPingDropRate",
}


def collect_history(last_counter):
    """Per-second slice of the dish ring buffer (get_history).

    Returns (block, end_counter): the history_samples payload block holding
    only samples newer than last_counter (bounded by MAX_HISTORY_SAMPLES),
    and the dish counter the caller must persist once the send is confirmed.
    Returns (None, None) if the dish is unreachable; (None, current) if there
    are simply no new samples yet.
    """
    h = grpc_call(DISH, '{"get_history":{}}')
    if not h:
        return None, None
    d = h.get("dishGetHistory", {})
    current = _int(d.get("current"))  # uint64 arrives as a JSON string
    if not isinstance(current, int) or current <= 0:
        return None, None
    if isinstance(last_counter, int) and last_counter > current:
        log(f"history: counter reset (last={last_counter} > current={current}) - dish reboot, resending ring")
        last_counter = None
    block = {"start_counter": 0, "sample_count": 0, "gap_s": 0}
    n = 0
    for out_name, src_name in HISTORY_FIELDS.items():
        samples, gap = slice_ring(d.get(src_name), current, last_counter, MAX_HISTORY_SAMPLES)
        block[out_name] = samples
        block["gap_s"] = max(block["gap_s"], gap)
        n = max(n, len(samples))
    if n == 0:
        return None, current
    block["sample_count"] = n
    block["start_counter"] = current - n
    if block["gap_s"]:
        log(f"history: gap_s={block['gap_s']} samples lost (ring/cap bound)")
    return block, current


def build_payload(execute_speedtest=False, force_speedtest=False, last_history_counter=None):
    dish = collect_dish()
    router, clients = collect_router()
    history, end_counter = collect_history(last_history_counter)
    speedtest = evaluate_speedtest(dish, execute_speedtest, force_speedtest)

    # composite, at-a-glance health flags derived from raw fields
    health = {}
    if dish:
        health["throttled"] = is_throttled(dish)
        health["obstructed"] = (dish.get("obstruction_fraction") or 0) > 0.01
        health["dish_ready"] = dish.get("ready")
    if router:
        health["cgnat"] = router.get("cgnat")
        health["high_drop"] = (router.get("pop_ping_drop_5m") or 0) > 0.05
    if history:
        # recent best achieved throughput - the at-a-glance "speed" number
        dl = [x for x in history["downlink_bps"] if isinstance(x, (int, float))]
        ul = [x for x in history["uplink_bps"] if isinstance(x, (int, float))]
        if dl:
            health["dl_peak_mbps"] = _round(max(dl) / 1e6, 2)
        if ul:
            health["ul_peak_mbps"] = _round(max(ul) / 1e6, 2)
    health["client_count"] = len(clients)

    # heartbeat-compatible base so the existing listener accepts it unchanged
    payload = {
        "mac": "00:00:00:00:00:00",
        "mfr_id": 0,
        "mfr_payload": "starlink_telemetry",
        "manufacturer_data": "0000",
        "type": "starlink",
        "schema_version": SCHEMA_VERSION,
        "hostname": HOSTNAME,
        "wg_ip": get_wg_ip(),
        "timestamp": int(time.time()),
        "health": health,
        "dish": dish,
        "router": router,
        "clients": clients,
        "speedtest": speedtest,
    }
    if history:
        payload["history_samples"] = history
    return payload, end_counter


def send(payload):
    try:
        r = subprocess.run(
            ["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
             "-X", "POST", SERVER_URL,
             "-H", "Content-Type: application/json",
             "-H", f"X-API-Key: {API_KEY}",
             "-d", json.dumps(payload)],
            timeout=15, capture_output=True)
        code = r.stdout.decode().strip()
        log(f"POST {SERVER_URL} -> {code} "
            f"(clients={len(payload['clients'])} "
            f"throttled={payload['health'].get('throttled')})")
        return code.startswith("2")
    except Exception as e:
        log(f"send error: {e}")
        return False


def _round(v, n=2):
    try:
        return round(float(v), n)
    except (TypeError, ValueError):
        return v


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return v


def once(print_only, force_speedtest=False):
    state = load_state()
    # dry run (--print) never triggers a real, data-consuming speedtest
    payload, end_counter = build_payload(
        execute_speedtest=not print_only,
        force_speedtest=force_speedtest,
        last_history_counter=state.get("last_history_counter"),
    )
    if print_only:
        print(json.dumps(payload, indent=2))
        return True
    if not API_KEY:
        log("SENSOR_API_KEY not set - refusing to send (use --print to preview)")
        return False
    ok = send(payload)
    if ok and end_counter:
        # re-load: evaluate_speedtest may have saved state meanwhile
        state = load_state()
        state["last_history_counter"] = end_counter
        save_state(state)
    return ok


def main():
    args = sys.argv[1:]
    print_only = "--print" in args
    force_speedtest = "--speedtest" in args
    interval = None
    if "--loop" in args:
        i = args.index("--loop")
        interval = int(args[i + 1]) if i + 1 < len(args) else 300

    if not os.path.exists(GRPCURL):
        log(f"grpcurl not found at {GRPCURL} - download it first")
        sys.exit(1)

    if interval:
        log(f"looping every {interval}s")
        while True:
            once(print_only, force_speedtest)
            time.sleep(interval)
    else:
        ok = once(print_only, force_speedtest)
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

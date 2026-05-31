# sensor-payload

Runtime Python pulled by `deploy/router_startup.sh` (in the `sensor` repo) at boot:
`forwarder.py` (BLE forwarder + dashboard) and `starlink_telemetry.py`.

No credentials live here — routers inject `SERVER_URL` / `SENSOR_API_KEY` via env.
Public so routers can fetch the raw files without a token.

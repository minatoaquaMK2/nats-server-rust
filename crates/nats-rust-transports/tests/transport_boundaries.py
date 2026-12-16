#!/usr/bin/env python3
"""Compare ordinary config acceptance and one unsupported session contract.

This reports actual differences; an intentional rejection is still a GAP.
Only the session check launches servers, each on loopback with fresh data.
"""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import tempfile

import paho.mqtt.client as paho
from client_interop import HOST, certs
from mqtt_interop import WAIT, broker
from queue import Queue

TLS = 'cert_file:"server.crt",key_file:"server.key",ca_file:"ca.crt"'
MQTT = 'jetstream {store_dir:"storage"}\nmqtt {port:-1'
CASES = {
    "tls_minimum_13": f'tls {{ {TLS}, min_version:"1.3" }}',
    "tls_info_fallback": f'tls {{ {TLS}, handshake_first:"100ms" }}',
    "tls_optional_client_auth": f'tls {{ {TLS}, verify:optional }}',
    "tls_certificate_mapping": f'tls {{ {TLS}, verify_and_map:true }}',
    "tls_mixed_plaintext": f'tls {{ {TLS} }}\nallow_non_tls:true',
    "tls_missing_server_key": 'tls { cert_file:"server.crt" }',
    "ws_requires_explicit_security_mode": 'websocket { port:-1 }',
    "ws_origin_policy": 'ws {port:-1,no_tls:true,allowed_origins:["https://example.test"]}',
    "ws_origin_wrong_scheme": 'ws {port:-1,no_tls:true,allowed_origins:["ws://example.test"]}',
    "ws_custom_response_headers": 'ws {port:-1,no_tls:true,headers {"X-App":"demo"}}',
    "ws_compression": 'ws {port:-1,no_tls:true,compression:true}',
    "ws_separate_authorization": 'ws {port:-1,no_tls:true,authorization {user:"demo",pass:"fixture"}}',
    "mqtt_requires_jetstream": 'mqtt {port:-1}',
    "mqtt_ack_settings": MQTT + ', ack_wait:"10s", max_ack_pending:256}',
    "mqtt_separate_authorization": MQTT + ',authorization {user:"demo",pass:"fixture"}}',
}


def accepted(binary, path, config):
    (path / "test.conf").write_text(f"host: {HOST}\n" + config + "\n")
    result = subprocess.run([binary, "-t", "-c", "test.conf"], cwd=path,
                            timeout=10, capture_output=True)
    if result.returncode not in (0, 1):
        raise RuntimeError(f"unexpected --test status: {result.returncode}")
    return result.returncode == 0


async def non_clean_session(binary, path):
    token = secrets.token_hex(20)
    async with broker(binary, path, token) as (_, port):
        responses = Queue()
        client = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="persistent-test",
                             clean_session=False, protocol=paho.MQTTv311,
                             reconnect_on_failure=False)
        client.username_pw_set("mqtt", token)
        client.on_connect = lambda c, u, f, r, p: responses.put((r.value, str(r)))
        client.connect(HOST, port)
        client.loop_start()
        try:
            value, reason = responses.get(timeout=WAIT)
            return {"accepted": value == 0, "reason": reason}
        finally:
            client.disconnect()
            client.loop_stop()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()
    binaries = {"go": args.go.resolve(strict=True), "rust": args.rust.resolve(strict=True)}
    report = {"sha256": {name: hashlib.sha256(path.read_bytes()).hexdigest()
                         for name, path in binaries.items()}, "config": {}, "non_clean": {}}
    for label, exe in binaries.items():
        with tempfile.TemporaryDirectory(prefix="transport-boundary-") as tmp:
            work = Path(tmp)
            certs(work)
            for name, cfg in CASES.items():
                report["config"].setdefault(name, {})[label] = accepted(exe, work, cfg)
            report["non_clean"][label] = await non_clean_session(exe, work)
    for name, status in report["config"].items():
        print("MATCH" if status["go"] == status["rust"] else "GAP", name, status)
    print("non_clean", report["non_clean"])
    if args.json:
        args.json.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

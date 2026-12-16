"""Pinned, well-formed top-level NATS config examples. Validation only, not feature certification."""
from pathlib import Path
import re
import shutil
import tempfile

from wire import check, same
from ops_cases import command

TLS = '{cert_file: "fixture.crt", key_file: "fixture.key"}'
# One value per upstream switch group. Aliases use the same fixture.
VALUES = {
    "listen": '"127.0.0.1:14422"', "client_advertise": '"127.0.0.1:14422"',
    "port": "14422", "server_name": '"local-fixture"', "host": '"127.0.0.1"',
    "debug": "true", "trace": "true", "trace_verbose": "true", "trace_headers": "true",
    "logtime": "false", "logtime_utc": "true", "mappings": '{"orders.>": "events.>"}',
    "disable_sublist_cache": "true", "accounts": "{DEMO:{}}", "default_sentinel": '""',
    "authorization": '{token: "example-fixture"}', "http": '"127.0.0.1:18222"',
    "https": '"127.0.0.1:18443"', "http_port": "18222", "https_port": "18443",
    "http_base_path": '"/observe"',
    "cluster": '{name: "test", listen: "127.0.0.1:16222"}',
    "gateway": '{name: "region", listen: "127.0.0.1:17222"}',
    "leaf": '{listen: "127.0.0.1:17422"}', "store_dir": '"store"',
    "jetstream": '{store_dir: "store"}', "logfile": '"local.log"',
    "logfile_size_limit": "1048576", "logfile_max_num": "3", "syslog": "false",
    "remote_syslog": '"udp://127.0.0.1:15514"', "pidfile": '"fixture.pid"',
    "ports_file_dir": '"."', "prof_port": "16060", "prof_block_rate": "1000",
    "max_control_line": "8192", "max_connect_line": "16384",
    "allowed_algorithms": '["ed25519-nkey"]', "max_payload": "65536",
    "max_pending": "4194304", "proxy_protocol": "true", "max_connections": "128",
    "max_traced_msg_len": "128", "max_subscriptions": "128", "max_sub_tokens": "32",
    "ping_interval": '"30s"', "ping_max": "4", "tls": TLS, "ocsp": "false",
    "allow_non_tls": "true", "write_deadline": '"3s"', "write_timeout": '"retry"',
    "lame_duck_duration": '"45s"', "lame_duck_grace_period": '"2s"',
    "operator": "[]", "resolver": "MEMORY", "resolver_tls": '{ca_file: "fixture.crt"}',
    "resolver_preload": "{}", "resolver_pinned_accounts": "[]",
    "no_auth_user": "guest", "system_account": "SYS", "no_system_account": "true",
    "no_header_support": "true", "trusted": "[]", "connect_error_reports": "30",
    "reconnect_error_reports": "30", "websocket": '{listen: "127.0.0.1:18080", no_tls: true}',
    "mqtt": '{listen: "127.0.0.1:11883"}', "server_tags": '["site:lab", "env:test"]',
    "server_metadata": '{color: "green"}', "feature_flags": "{js_ack_fc_v2: false}",
    "default_js_domain": "{}", "ocsp_cache": "false", "no_fast_producer_stall": "true",
    "max_closed_clients": "32", "proxies": "{trusted: []}",
}

DEPENDENCIES = {
    "mqtt": 'server_name: fixture\njetstream { store_dir: "store" }\n',
    "https": "tls: " + TLS + "\n", "https_port": "tls: " + TLS + "\n",
    "ocsp": "tls: " + TLS + "\n", "allow_non_tls": "tls: " + TLS + "\n",
    "no_auth_user": 'authorization { users: [{user: guest, password: fixture}] }\n',
    "system_account": "accounts { SYS: {} }\n",
    "resolver_preload": "resolver: MEMORY\n",
    "resolver_pinned_accounts": "resolver: MEMORY\n",
    "operator": "resolver: MEMORY\n",
}

EMPTY = {"default_sentinel", "operator", "resolver_preload", "resolver_pinned_accounts", "trusted",
         "default_js_domain", "proxies"}


def examples(index):
    groups = index["config_top_level_cases"]
    canonical = {row["names"][0] for row in groups}
    same(canonical, set(VALUES), "exact upstream switch group coverage")
    result = {}
    for row in groups:
        primary = row["names"][0]
        for alias in row["names"]:
            text = DEPENDENCIES.get(primary, "") + f"{alias}: {VALUES[primary]}\n"
            result[alias] = {"top_level": primary, "file": text, "line": row["line"],
                             "neutral_fixture": primary in EMPTY or VALUES[primary] == "false"}
    same(len(result), 101, "all registered config names")
    return result


def config_fixture(name, definition, pem):
    def check_config(exe):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root / "example.conf"
            text = definition["file"]
            if "fixture.crt" in text:
                shutil.copyfile(pem / "server.crt", root / "fixture.crt")
                shutil.copyfile(pem / "server.key", root / "fixture.key")
            cfg.write_text(text)
            rc, out, err = command(exe, "-t", "-c", str(cfg), directory=tmp)
            message = out + err
            same(rc, 0, f"{name}: {message.strip()[:200]}")
            check("is valid" in message, f"{name}: missing successful validation confirmation")
            hashes = re.findall(r"sha256:[a-f0-9]{64}", message)
            return {"accepted": True, "digest": hashes, "neutral_fixture": definition["neutral_fixture"]}
    check_config.paired = False
    return check_config

#!/usr/bin/env python3
"""Emit a topology client_join then client_leave pair to stdout.

  python3 topology.py --mode wired
  python3 topology.py --mode wireless --gap 5
"""

import argparse
import json
import sys
import time

from _common import dash_mac, now_micros
from _config import (
    AP_CLOUD_HEADER,
    AP_INFRA_GROUP_ID,
    AP_MAC,
    CLIENT_MAC,
    SWITCH_CLOUD_HEADER,
    SWITCH_INFRA_GROUP_ID,
    SWITCH_MAC,
    WIRED_PORT_NAME,
    WIRED_VLAN_ID,
    WIRELESS_AAA_REPLY,
    WIRELESS_AAA_SERVER,
    WIRELESS_AAA_USERNAME,
    WIRELESS_BAND,
    WIRELESS_CHANNEL,
    WIRELESS_CHANNEL_WIDTH,
    WIRELESS_CLIENT_IP,
    WIRELESS_NETWORK_ID,
    WIRELESS_RSSI,
    WIRELESS_SSID,
)


def _wired_aaa() -> dict | None:
    return None


def _wireless_aaa() -> dict:
    return {
        "aaa_port": 1812,
        "aaa_radius_attributes": [
            {"attr": 1, "desc": "", "val": WIRELESS_AAA_USERNAME},
            {"attr": 18, "desc": "", "val": WIRELESS_AAA_REPLY},
        ],
        "aaa_replymsg": WIRELESS_AAA_REPLY,
        "aaa_rtt": 20,
        "aaa_server": WIRELESS_AAA_SERVER,
        "aaa_username": WIRELESS_AAA_USERNAME,
    }


def _wired_port_params(event: str) -> dict:
    # client_leave drops the vlan_id (matches production payload).
    if event == "client_join":
        return {"port_name": WIRED_PORT_NAME, "vlan_id": WIRED_VLAN_ID}
    return {"port_name": WIRED_PORT_NAME}


def _wireless_port_params(event: str) -> dict:
    # client_leave only carries band; join carries full RF context.
    if event == "client_join":
        return {
            "ssid": WIRELESS_SSID,
            "band": WIRELESS_BAND,
            "channel": WIRELESS_CHANNEL,
            "channel_width": WIRELESS_CHANNEL_WIDTH,
            "rssi": WIRELESS_RSSI,
            "network_id": WIRELESS_NETWORK_ID,
        }
    return {"band": WIRELESS_BAND}


def build_message(mode: str, event: str, sequence: int) -> dict:
    is_wireless = mode == "wireless"
    msg = {
        "type": event,
        "reporter_shard_id": 0,
        "infra_group_id": AP_INFRA_GROUP_ID if is_wireless else SWITCH_INFRA_GROUP_ID,
        "client": dash_mac(CLIENT_MAC),
        "infra_group_infra": AP_MAC if is_wireless else SWITCH_MAC,
        "connection_type": "wireless" if is_wireless else "wired",
        "port_params": (_wireless_port_params if is_wireless else _wired_port_params)(event),
        "aaa_data": _wireless_aaa() if is_wireless else _wired_aaa(),
        "cloud-header": dict(AP_CLOUD_HEADER if is_wireless else SWITCH_CLOUD_HEADER),
        "sequence_number": sequence,
        "timestamp": now_micros(),
    }
    if is_wireless and event == "client_join":
        msg["ipaddress"] = WIRELESS_CLIENT_IP
    return msg


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--mode",
        choices=["wired", "wireless"],
        default="wired",
        help="connection_type for the join/leave pair (default: wired)",
    )
    p.add_argument(
        "--gap",
        type=float,
        default=2.0,
        help="seconds between join and leave (default: 2)",
    )
    return p.parse_args()


def emit(mode: str, event: str, sequence: int) -> None:
    msg = build_message(mode, event, sequence)
    json.dump(msg, sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")
    sys.stdout.flush()


def main() -> int:
    args = parse_args()
    emit(args.mode, "client_join", 1)
    time.sleep(args.gap)
    emit(args.mode, "client_leave", 2)
    return 0


if __name__ == "__main__":
    sys.exit(main())

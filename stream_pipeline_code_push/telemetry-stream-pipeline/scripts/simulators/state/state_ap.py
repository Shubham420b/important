#!/usr/bin/env python3
"""Emit one AP state telemetry message to stdout."""

import copy
import json
import random
import sys

from _common import (
    jitter,
    load_sample,
    now_micros,
    now_seconds,
    random_mac_colon,
    random_uptime,
    walk_counters,
)
from _config import CLOUD_HEADER, SERIAL

SAMPLE = load_sample("apsample.json")


def _state_cloud_header() -> dict:
    # In-state subset drops shasta-site-venue.
    return {k: v for k, v in CLOUD_HEADER.items() if k != "shasta-site-venue"}


def _scrub_clients(clients: list) -> None:
    for c in clients:
        c["mac"] = random_mac_colon().lower()


def _scrub_associations(assoc_list: list, bssid_for_ssid: str) -> None:
    for a in assoc_list:
        a["bssid"] = bssid_for_ssid
        a["station"] = random_mac_colon().lower()
        if "rssi" in a:
            a["rssi"] = random.randint(-85, -25)
        if "ack_signal" in a:
            a["ack_signal"] = a["rssi"] if "rssi" in a else random.randint(-85, -25)
        if "ack_signal_avg" in a:
            a["ack_signal_avg"] = a.get("ack_signal", -55)
        if "connected" in a:
            a["connected"] = jitter(a["connected"], 0.20)
        if "inactive" in a:
            a["inactive"] = random.randint(0, 60)
        walk_counters(a)


def build_message() -> dict:
    msg = copy.deepcopy(SAMPLE)

    msg["timestamp"] = now_micros()
    msg["reporter_shard_id"] = random.randint(0, 7)
    msg["cloud-header"] = dict(CLOUD_HEADER)

    payload = msg["payload"]
    params = payload["params"]
    params["serial"] = SERIAL
    state = params["state"]
    state["cloud-header"] = _state_cloud_header()

    unit = state.get("unit", {})
    if "localtime" in unit:
        unit["localtime"] = now_seconds()
    if "uptime" in unit:
        unit["uptime"] = random_uptime()
    if "load" in unit and isinstance(unit["load"], list):
        unit["load"] = [round(random.uniform(0.0, 4.0), 4) for _ in unit["load"]]
    if "temperature" in unit:
        unit["temperature"] = round(random.uniform(35.0, 75.0), 1)
    mem = unit.get("memory", {})
    if isinstance(mem, dict):
        total = mem.get("total")
        if isinstance(total, int) and total > 0:
            mem["free"] = random.randint(int(total * 0.10), int(total * 0.70))
            mem["cached"] = random.randint(int(total * 0.05), int(total * 0.30))
            mem["buffered"] = random.randint(0, int(total * 0.05))

    hc = state.get("healthcheck", {})
    if isinstance(hc, dict):
        hc_data = hc.get("data", {}).get("unit", {})
        if isinstance(hc_data, dict) and "memory" in hc_data:
            hc_data["memory"] = random.randint(20, 80)
        if "sanity" in hc:
            hc["sanity"] = random.choice([100, 100, 100, 99, 95])

    for iface in state.get("interfaces", []):
        if "clients" in iface and isinstance(iface["clients"], list):
            _scrub_clients(iface["clients"])
        walk_counters(iface.get("counters", {}))
        walk_counters(iface.get("delta_counters", {}))
        for ssid in iface.get("ssids", []):
            bssid = random_mac_colon().lower()
            ssid["bssid"] = bssid
            walk_counters(ssid.get("counters", {}))
            walk_counters(ssid.get("delta_counters", {}))
            _scrub_associations(ssid.get("associations", []), bssid)

    walk_counters(state.get("link-state", {}))

    return msg


if __name__ == "__main__":
    json.dump(build_message(), sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")

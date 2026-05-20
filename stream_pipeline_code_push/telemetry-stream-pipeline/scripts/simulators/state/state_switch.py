#!/usr/bin/env python3
"""Emit one switch state telemetry message to stdout."""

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

SAMPLE = load_sample("switchsample.json")


def _refresh_mac_list(mac_list_entry: dict) -> None:
    if not isinstance(mac_list_entry, dict):
        return
    for port_name, vlans in mac_list_entry.items():
        if port_name == "overflow":
            continue
        if not isinstance(vlans, dict):
            continue
        for vlan_id, macs in vlans.items():
            if not isinstance(macs, list):
                continue
            vlans[vlan_id] = [random_mac_colon() for _ in macs]


def _refresh_interface_clients(clients: list) -> None:
    for c in clients:
        if "mac" in c:
            c["mac"] = random_mac_colon()


def build_message() -> dict:
    msg = copy.deepcopy(SAMPLE)

    msg["timestamp"] = now_micros()
    msg["reporter_shard_id"] = random.randint(0, 7)
    msg["cloud-header"] = dict(CLOUD_HEADER)

    payload = msg["payload"]
    params = payload["params"]
    params["serial"] = SERIAL
    state = params["state"]

    unit = state.get("unit", {})
    if "localtime" in unit:
        unit["localtime"] = now_seconds()
    if "uptime" in unit:
        unit["uptime"] = random_uptime()
    if "delta_uptime" in unit:
        unit["delta_uptime"] = random.randint(30, 120)
    if "load" in unit and isinstance(unit["load"], list):
        unit["load"] = [round(random.uniform(0.0, 1.5), 6) for _ in unit["load"]]
    mem = unit.get("memory", {})
    if isinstance(mem, dict):
        total = mem.get("total")
        if isinstance(total, int) and total > 0:
            mem["free"] = random.randint(int(total * 0.20), int(total * 0.80))
            mem["cached"] = random.randint(int(total * 0.02), int(total * 0.10))
            mem["buffered"] = random.randint(0, int(total * 0.02))
    poe = unit.get("poe", {})
    if isinstance(poe, dict) and "power-consumed" in poe:
        poe["power-consumed"] = random.choice([0, 0, 0, random.randint(0, 200000)])

    for iface in state.get("interfaces", []):
        if "uptime" in iface:
            iface["uptime"] = unit.get("uptime", iface["uptime"])
        if "clients" in iface and isinstance(iface["clients"], list):
            _refresh_interface_clients(iface["clients"])
        walk_counters(iface.get("counters", {}))

    upstream = state.get("link-state", {}).get("upstream", {})
    for port_name, port in upstream.items():
        walk_counters(port.get("counters", {}))
        walk_counters(port.get("delta_counters", {}))
        tx = port.get("transceiver-info")
        if isinstance(tx, dict):
            if "rx-optical-power" in tx:
                tx["rx-optical-power"] = round(random.uniform(-8.0, -3.0), 4)
            if "tx-optical-power" in tx:
                tx["tx-optical-power"] = round(random.uniform(-4.0, -1.0), 4)
            if "temperature" in tx:
                tx["temperature"] = round(random.uniform(25.0, 70.0), 4)

    _refresh_mac_list(state.get("mac-address-list", {}))

    return msg


if __name__ == "__main__":
    json.dump(build_message(), sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")

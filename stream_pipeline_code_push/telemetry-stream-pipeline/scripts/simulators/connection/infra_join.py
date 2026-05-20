#!/usr/bin/env python3
"""Emit one infra_join message to stdout."""

import json
import random
import sys
from datetime import datetime, timedelta, timezone

from _common import colon_mac, now_micros, random_public_ip
from _config import CLOUD_HEADER, MAC


def build_wifi_macs(mac_no_sep: str) -> list:
    bssid_5g_base = colon_mac(mac_no_sep[:10] + "5f")
    bssid_2g_base = colon_mac(mac_no_sep[:10] + "60")

    def variants(base: str) -> list:
        head = base[:-2]
        suffixes = ["f8", "fa", "fe", "f2", "f6", "ea", "ee", "e2"]
        return [head + s for s in suffixes]

    return [
        {"band": [["5G"]], "bssids": variants(bssid_5g_base)},
        {"band": [["2G"]], "bssids": variants(bssid_2g_base)},
    ]


def build_certificate_metadata() -> dict:
    now = datetime.now(timezone.utc)
    return {
        "common_name":     MAC.upper(),
        "creation_date":   now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expiration_date": (now + timedelta(days=365 * 5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "signing_ca":      "CN=OpenLAN Device Issuing CA",
    }


def build_capabilities(mac_no_sep: str) -> dict:
    return {
        "compatible":     "edgecore_eap102",
        "compress_cmd":   True,
        "country":        "US",
        "country_codes":  ["US", "CA", "EU", "AU", "TW", "JP", "PH", "TH"],
        "default-config": True,
        "label_macaddr":  colon_mac(mac_no_sep),
        "macaddr": {
            "lan": colon_mac(mac_no_sep[:10] + "5e"),
            "wan": colon_mac(mac_no_sep),
        },
        "model":    "Edgecore EAP102",
        "network":  {"lan": ["eth1"], "wan": ["eth0"]},
        "platform": "ap",
        "switch":   [{"enable": False, "name": "switch0", "reset": False}],
        "switch_ports": {},
        "version": {
            "ap":     {"major": 4, "minor": 2, "patch": 0},
            "schema": {"major": 4, "minor": 2, "patch": 0},
        },
        "wifi": {
            "platform/soc/c000000.wifi1": {
                "band":         ["5G"],
                "channels":     [36, 40, 44, 48, 52, 56, 60, 64, 100, 104, 108, 112, 116, 120,
                                 124, 128, 132, 136, 140, 144, 149, 153, 157, 161, 165],
                "dfs_channels": [52, 56, 60, 64, 100, 104, 108, 112, 116, 120,
                                 124, 128, 132, 136, 140, 144],
                "frequencies":  [5180, 5200, 5220, 5240, 5260, 5280, 5300, 5320, 5500, 5520,
                                 5540, 5560, 5580, 5600, 5620, 5640, 5660, 5680, 5700, 5720,
                                 5745, 5765, 5785, 5805, 5825],
                "he_mac_capa":  [12, 0, 24, 154, 64, 16],
                "he_phy_capa":  [4, 96, 76, 136, 127, 219, 131, 156, 1, 12, 0],
                "ht_capa":      6639,
                "htmode":       ["HT20", "HT40", "VHT20", "VHT40", "VHT80",
                                 "VHT80+80", "VHT160", "HE20", "HE40", "HE80"],
                "is_morse_phy": False,
                "rx_ant":       240,
                "rx_ant_avail": 240,
                "tx_ant":       240,
                "tx_ant_avail": 240,
                "vht_capa":     865860090,
            },
            "platform/soc/c000000.wifi1+1": {
                "band":         ["2G"],
                "channels":     [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
                "frequencies":  [2412, 2417, 2422, 2427, 2432, 2437, 2442,
                                 2447, 2452, 2457, 2462],
                "he_mac_capa":  [12, 0, 24, 154, 64, 0],
                "he_phy_capa":  [2, 96, 12, 136, 127, 193, 131, 156, 1, 12, 0],
                "ht_capa":      6639,
                "htmode":       ["HT20", "HT40", "VHT20", "VHT40", "VHT80", "HE20", "HE40"],
                "is_morse_phy": False,
                "rx_ant":       3,
                "rx_ant_avail": 3,
                "tx_ant":       3,
                "tx_ant_avail": 3,
                "vht_capa":     865696146,
            },
        },
    }


def build_message() -> dict:
    return {
        "type":              "infra_join",
        "infra_group_id":    random.randint(1, 9999),
        "infra_group_infra": MAC,
        "infra_public_ip":   random_public_ip(),
        "reporter_shard_id": random.randint(0, 7),
        "connect_message_payload": {
            "jsonrpc": "2.0",
            "method":  "connect",
            "params": {
                "capabilities": build_capabilities(MAC),
                "defaults":     {"country": "US"},
                "discovery":    {"type": "OpenLAN", "updated": int(now_micros() / 1_000_000)},
                "firmware":     "OpenWrt 24.10.5 r29087-d9c5716d1d / Shasta-AP-NOS Rel 4.1 build 8",
                "reason":       "shasta-wd: discovery: gateway.json invalid, ubus=ok, mem=ok, tmpfs=ok, cmd=ok, gw=n/a, inet=n/a, dns=n/a",
                "serial":       MAC,
                "uuid":         1,
                "wifi-macaddresses": {"wifi-macaddresses": build_wifi_macs(MAC)},
            },
        },
        "cloud-header":         dict(CLOUD_HEADER),
        "timestamp":            now_micros(),
        "certificate_metadata": build_certificate_metadata(),
    }


if __name__ == "__main__":
    json.dump(build_message(), sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")

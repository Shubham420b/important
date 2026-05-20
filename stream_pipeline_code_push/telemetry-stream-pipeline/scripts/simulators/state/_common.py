import json
import os
import random
import time
from typing import Any


def now_micros() -> int:
    return int(time.time() * 1_000_000)


def now_seconds() -> int:
    return int(time.time())


def load_sample(filename: str) -> dict:
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, filename), "r") as f:
        return json.load(f)


def random_mac_colon() -> str:
    return ":".join(f"{random.randint(0, 255):02x}" for _ in range(6)).upper()


def random_ipv4() -> str:
    return f"192.168.{random.randint(0, 254)}.{random.randint(1, 254)}"


def jitter(value: int, pct: float = 0.10) -> int:
    if value <= 0:
        return value
    delta = int(value * pct)
    if delta == 0:
        return value
    return max(0, value + random.randint(-delta, delta))


def grow(value: int, low: int, high: int) -> int:
    return value + random.randint(low, high)


def random_uptime(min_seconds: int = 60, max_seconds: int = 3600) -> int:
    return random.randint(min_seconds, max_seconds)


def walk_counters(node: Any) -> None:
    """Grow byte/packet/multicast counters in place; bump errors/drops rarely.
    Zero-valued counters stay zero (idle ports).
    """
    if isinstance(node, dict):
        for k, v in list(node.items()):
            if isinstance(v, (dict, list)):
                walk_counters(v)
                continue
            if not isinstance(v, int) or v == 0:
                continue
            if k in ("rx_bytes", "tx_bytes"):
                node[k] = grow(v, 1000, 200_000)
            elif k in ("rx_packets", "tx_packets"):
                node[k] = grow(v, 10, 2_000)
            elif k == "multicast":
                node[k] = grow(v, 10, 1_500)
            elif k in (
                "rx_dropped", "tx_dropped",
                "rx_error", "tx_error",
                "rx_errors", "tx_errors",
                "collisions",
            ):
                if random.random() < 0.05:
                    node[k] = v + 1
    elif isinstance(node, list):
        for item in node:
            walk_counters(item)

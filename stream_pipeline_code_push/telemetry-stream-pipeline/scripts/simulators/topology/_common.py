import time


def dash_mac(mac_no_sep: str) -> str:
    """Topology payloads use dash-separated client MACs (e.g. aa-bb-cc-dd-ee-ff)."""
    return "-".join(mac_no_sep[i:i + 2] for i in range(0, 12, 2))


def now_micros() -> int:
    return int(time.time() * 1_000_000)

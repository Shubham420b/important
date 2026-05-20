import random
import time


def colon_mac(mac_no_sep: str) -> str:
    return ":".join(mac_no_sep[i:i + 2] for i in range(0, 12, 2))


def now_micros() -> int:
    return int(time.time() * 1_000_000)


def random_public_ip() -> str:
    octets = [random.randint(1, 254) for _ in range(4)]
    port = random.randint(10000, 65000)
    return f"{octets[0]}.{octets[1]}.{octets[2]}.{octets[3]}:{port}"

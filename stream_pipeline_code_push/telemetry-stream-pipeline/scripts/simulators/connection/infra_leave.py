#!/usr/bin/env python3
"""Emit one infra_leave message to stdout."""

import json
import random
import sys

from _common import now_micros
from _config import CLOUD_HEADER, MAC


def build_message() -> dict:
    return {
        "type":              "infra_leave",
        "infra_group_id":    random.randint(1, 9999),
        "infra_group_infra": MAC,
        "reporter_shard_id": random.randint(0, 7),
        "cloud-header":      dict(CLOUD_HEADER),
        "timestamp":         now_micros(),
    }


if __name__ == "__main__":
    json.dump(build_message(), sys.stdout, separators=(",", ":"))
    sys.stdout.write("\n")

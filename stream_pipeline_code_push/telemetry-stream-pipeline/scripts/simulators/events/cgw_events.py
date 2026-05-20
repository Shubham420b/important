#!/usr/bin/env python3
"""Emit CGW infra_realtime events to stdout.

  python3 cgw_events.py                       # all templates
  python3 cgw_events.py --only wifi.start,wifi.stop
  python3 cgw_events.py --list
"""

import argparse
import copy
import json
import os
import sys
import time

from _config import CLOUD_HEADER, SERIAL

_HERE = os.path.dirname(os.path.abspath(__file__))


def load_templates() -> dict:
    """Parse `# N. name (notes)` header lines, each followed by one JSON line."""
    templates: dict = {}
    pending_name: str | None = None
    with open(os.path.join(_HERE, "cgwsample.txt")) as f:
        for line in f:
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith("#"):
                body = stripped.lstrip("#").strip()
                parts = body.split(". ", 1)
                if len(parts) == 2 and parts[0].isdigit():
                    name = parts[1].split(" (", 1)[0].strip()
                    pending_name = name
                continue
            if pending_name is None:
                continue
            templates[pending_name] = json.loads(stripped)
            pending_name = None
    return templates


def now_micros() -> int:
    return int(time.time() * 1_000_000)


def now_seconds() -> int:
    return int(time.time())


def _inner_cloud_header() -> dict:
    # Nested cloud-header drops shasta-site-venue.
    return {k: v for k, v in CLOUD_HEADER.items() if k != "shasta-site-venue"}


def _overlay_payload_dict(payload: dict) -> None:
    params = payload.get("params")
    if not isinstance(params, dict):
        return

    if "serial" in params:
        params["serial"] = SERIAL

    data = params.get("data")
    if not isinstance(data, dict):
        return
    event = data.get("event")
    if not (isinstance(event, list) and len(event) == 2):
        return

    event[0] = now_seconds()

    inner = event[1]
    if not isinstance(inner, dict):
        return
    inner_payload = inner.get("payload")
    if isinstance(inner_payload, dict):
        if "cloud-header" in inner_payload:
            inner_payload["cloud-header"] = _inner_cloud_header()
    if "timestamp" in inner:
        inner["timestamp"] = now_seconds()


def _overlay_payload_string(payload_str: str) -> str:
    # pipeline.unit.boot-up wraps the inner dict in a JSON-encoded string.
    try:
        decoded = json.loads(payload_str)
    except json.JSONDecodeError:
        return payload_str
    if isinstance(decoded, dict):
        _overlay_payload_dict(decoded)
    return json.dumps(decoded, separators=(",", ":"))


def stamp_identity(msg: dict) -> None:
    if "cloud-header" in msg:
        msg["cloud-header"] = dict(CLOUD_HEADER)

    payload = msg.get("payload")
    if isinstance(payload, dict):
        _overlay_payload_dict(payload)
    elif isinstance(payload, str):
        msg["payload"] = _overlay_payload_string(payload)


def build_message(template: dict) -> dict:
    msg = copy.deepcopy(template)
    stamp_identity(msg)
    msg["timestamp"] = now_micros()
    return msg


def parse_args(templates: dict) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--only", help="comma-separated event names")
    p.add_argument("--list", action="store_true", help="print available names and exit")
    args = p.parse_args()

    if args.list:
        for name in templates:
            print(f"  {name}")
        sys.exit(0)

    return args


def main() -> int:
    templates = load_templates()
    args = parse_args(templates)

    if args.only:
        wanted = [s.strip() for s in args.only.split(",") if s.strip()]
        unknown = [s for s in wanted if s not in templates]
        if unknown:
            print(f"unknown event(s): {', '.join(unknown)}", file=sys.stderr)
            print("run with --list to see available names.", file=sys.stderr)
            return 2
        names = wanted
    else:
        names = list(templates.keys())

    out = sys.stdout
    for name in names:
        msg = build_message(templates[name])
        json.dump(msg, out, separators=(",", ":"))
        out.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

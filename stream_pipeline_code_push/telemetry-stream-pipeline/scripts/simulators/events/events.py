#!/usr/bin/env python3
"""Emit shasta-events to stdout.

  python3 events.py                          # all events
  python3 events.py --only shasta_ap_blink,shasta_ping
  python3 events.py --list
"""

import argparse
import copy
import json
import os
import sys
import time

from _config import EMAIL, IDENTITY_ID, INFRA_NAME, SERIAL, USER_NAME

_HERE = os.path.dirname(os.path.abspath(__file__))


def load_templates() -> dict:
    """Parse `# N. name` header lines, each followed by one JSON line."""
    templates: dict = {}
    pending_name: str | None = None
    with open(os.path.join(_HERE, "shastasample.txt")) as f:
        for line in f:
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith("#"):
                parts = stripped.lstrip("#").strip().split(". ", 1)
                if len(parts) == 2 and parts[0].isdigit():
                    pending_name = parts[1].strip()
                continue
            if pending_name is None:
                continue
            templates[pending_name] = json.loads(stripped)
            pending_name = None
    return templates


def now_seconds() -> int:
    return int(time.time())


def stamp_identity(ev: dict) -> None:
    """Overlay configured identity wherever the template carries the key."""
    ev["id"] = IDENTITY_ID

    outer = ev["message"]["data"]["payload"]
    if "serial" in outer:
        outer["serial"] = SERIAL

    inner = outer.get("payload", {})
    if "identity_id" in inner:
        inner["identity_id"] = IDENTITY_ID
    if "user_name" in inner:
        inner["user_name"] = USER_NAME
    if "email" in inner:
        inner["email"] = EMAIL
    if "infra_name" in inner:
        inner["infra_name"] = INFRA_NAME


def build_event(name: str, template: dict) -> dict:
    ev = copy.deepcopy(template)
    stamp_identity(ev)
    ev["message"]["data"]["payload"]["timestamp"] = now_seconds()
    return ev


def parse_args(templates: dict) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--only", help="comma-separated event names")
    p.add_argument("--list", action="store_true", help="print available names and exit")
    args = p.parse_args()

    if args.list:
        for name in sorted(templates):
            t = templates[name]["message"]["data"]["payload"].get("type")
            print(f"  type={t:<3} {name}")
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
        ev = build_event(name, templates[name])
        json.dump(ev, out, separators=(",", ":"))
        out.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

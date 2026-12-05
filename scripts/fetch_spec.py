"""Fetch the pinned OpenAPI document, verify its digest, and copy it to --dest."""

import argparse
import json
import shutil
import sys
from pathlib import Path

from serverless_emulator.spec import SpecError, load_spec


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", type=Path, required=True)
    parser.add_argument("--pin", type=Path, default=Path("spec-pin.json"))
    parser.add_argument("--cache-dir", type=Path, default=Path(".cache"))
    args = parser.parse_args()
    try:
        load_spec(pin=args.pin, cache_dir=args.cache_dir)
    except SpecError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    digest = json.loads(args.pin.read_text())["sha256"]
    args.dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(args.cache_dir / f"openapi-{digest}.json", args.dest)
    return 0


if __name__ == "__main__":
    sys.exit(main())

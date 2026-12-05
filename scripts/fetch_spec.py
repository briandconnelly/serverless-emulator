"""Fetch the pinned OpenAPI document, verify its digest, and copy it to --dest.

The pin is the package's `spec-pin.json`; the verified document is cached in
`EMULATOR_CACHE_DIR` (default `~/.cache/serverless-emulator`) unless --cache-dir is given.
"""

import argparse
import shutil
import sys
from pathlib import Path

from serverless_emulator.spec import SpecError, default_cache_dir, load_spec, read_pin


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", type=Path, required=True)
    parser.add_argument("--cache-dir", type=Path, default=None)
    args = parser.parse_args()
    cache_dir = args.cache_dir or default_cache_dir()
    try:
        load_spec(cache_dir=cache_dir)
        _, digest = read_pin()
    except SpecError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    args.dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(cache_dir / f"openapi-{digest}.json", args.dest)
    return 0


if __name__ == "__main__":
    sys.exit(main())

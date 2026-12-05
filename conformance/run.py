"""Conformance CLI.

    uv run python -m conformance.run --target {real,emulator} [--scenario NAME ...]
        [--include-slow] [--raw-dir DIR] [--emulator-url URL]
    uv run python -m conformance.run --promote NAME ... [--raw-dir DIR]

`--target real` reads `RUNPOD_API_KEY` and `CONFORMANCE_HANDLER_IMAGE` from the
environment; the key is never logged, printed or written. Fixtures go to `--raw-dir`
(outside the checkout); `--promote` is the only path that writes `fixtures/`. Every
fixture passes `redact_check` before it is written.
"""

import argparse
import json
import os
import sys
import time
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from conformance.normalize import RedactionError, redact_check, spec_allowlist
from conformance.scenarios import (
    SCENARIOS,
    CheckpointError,
    RawStep,
    Recorder,
    Scenario,
    ScenarioContext,
)
from conformance.targets import EmulatorTarget, RealTarget, Target
from serverless_emulator.spec import SpecError, load_spec

REPO = Path(__file__).resolve().parent.parent
FIXTURES_DIR = REPO / "fixtures"
DEFAULT_RAW_DIR = Path.home() / ".cache" / "serverless-emulator" / "conformance-raw"
DEFAULT_EMULATOR_URL = "http://localhost:8000"
# Any image works against the emulator; this is the local tag the README builds.
DEFAULT_EMULATOR_IMAGE = "conformance-handler:dev"


@dataclass
class ScenarioResult:
    name: str
    fixture: dict | None = None
    error: str | None = None
    checkpoints: list[tuple[str, bool]] = field(default_factory=list)
    cleanup_failures: list[str] = field(default_factory=list)
    unlisted_literals: set[tuple[str, str]] = field(default_factory=set)
    # Unnormalized responses, in memory only (tests inspect them); never written.
    raw_steps: list[RawStep] = field(default_factory=list)


def cleanup(target: Target, created: Sequence[tuple[str, str]]) -> list[str]:
    """Delete created endpoints, then templates, newest first. A 404 counts as deleted
    (e.g. a bound template removed with its endpoint). Returns what could not be deleted.
    """
    failures = []
    for kind, path in (("endpoint", "/v2/serverless"), ("template", "/v2/templates")):
        for resource_kind, resource_id in reversed(created):
            if resource_kind != kind:
                continue
            try:
                status = target.request("management", "DELETE", f"{path}/{resource_id}")
                if not (200 <= status.status_code < 300 or status.status_code == 404):
                    failures.append(f"{kind} {resource_id}: HTTP {status.status_code}")
            except httpx.HTTPError as exc:
                failures.append(f"{kind} {resource_id}: {type(exc).__name__}")
    return failures


def run_scenario(
    target: Target,
    scenario: Scenario,
    *,
    handler_image: str,
    allowed_keys: frozenset[str],
    literals: Mapping[str, frozenset[str]],
    source: str,
    sleep: Callable[[float], None] = time.sleep,
) -> ScenarioResult:
    """Run one scenario, always cleaning up; build and check its fixture if it passed."""
    recorder = Recorder(allowed_keys, literals)
    ctx = ScenarioContext(handler_image=handler_image, sleep=sleep)
    result = ScenarioResult(scenario.name)
    try:
        scenario.run(target, recorder, ctx)
    except CheckpointError as exc:
        result.error = f"checkpoint failed: {exc}"
    except httpx.HTTPError as exc:
        result.error = f"request failed: {type(exc).__name__}"
    except Exception as exc:
        # A response the scenario did not expect (e.g. a 2xx without an id), or a bug.
        # Only the type and location: the message may quote a response.
        frame = traceback.extract_tb(exc.__traceback__)[-1]
        where = f"{Path(frame.filename).name}:{frame.lineno}"
        result.error = f"unexpected {type(exc).__name__} at {where}"
    finally:
        result.cleanup_failures = cleanup(target, ctx.created)
        result.checkpoints = ctx.checkpoints
        result.raw_steps = recorder.steps
    result.unlisted_literals = recorder.unlisted_literals()
    if result.error is None:
        fixture = recorder.fixture(scenario.name, source)
        try:
            redact_check(fixture)
        except RedactionError as exc:
            result.error = str(exc)
        else:
            result.fixture = fixture
    return result


def write_fixture(directory: Path, fixture: dict) -> Path:
    redact_check(fixture)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{fixture['scenario']}.json"
    path.write_text(json.dumps(fixture, indent=2, sort_keys=True) + "\n")
    return path


def promote(names: Sequence[str], raw_dir: Path) -> int:
    for name in names:
        source = raw_dir / f"{name}.json"
        if not source.exists():
            print(f"error: no raw fixture {source}", file=sys.stderr)
            return 2
        fixture = json.loads(source.read_text())
        if fixture.get("source") != "public Runpod API":
            print(f"error: {name} was not recorded against real Runpod", file=sys.stderr)
            return 2
        try:
            path = write_fixture(FIXTURES_DIR, fixture)
        except RedactionError as exc:
            print(f"error: {name}: {exc}", file=sys.stderr)
            return 1
        print(f"promoted {name} -> {path.relative_to(REPO)}")
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m conformance.run", description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", choices=("real", "emulator"))
    mode.add_argument("--promote", nargs="+", metavar="NAME")
    parser.add_argument("--scenario", action="append", choices=sorted(SCENARIOS), default=[])
    parser.add_argument("--include-slow", action="store_true")
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--emulator-url", default=DEFAULT_EMULATOR_URL)
    return parser


def _select(names: Sequence[str], include_slow: bool) -> list[Scenario] | str:
    chosen = [SCENARIOS[n] for n in names] if names else list(SCENARIOS.values())
    slow = [s.name for s in chosen if s.slow]
    if slow and not include_slow:
        if names:
            return f"{', '.join(slow)} {'is' if len(slow) == 1 else 'are'} slow: add --include-slow"
        chosen = [s for s in chosen if not s.slow]
    return chosen


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    raw_dir: Path = args.raw_dir.expanduser().resolve()
    if raw_dir.is_relative_to(REPO):
        print(f"error: --raw-dir must be outside the checkout ({REPO})", file=sys.stderr)
        return 2
    if args.promote:
        return promote(args.promote, raw_dir)

    selected = _select(args.scenario, args.include_slow)
    if isinstance(selected, str):
        print(f"error: {selected}", file=sys.stderr)
        return 2
    try:
        spec = load_spec(pin=REPO / "spec-pin.json", cache_dir=REPO / ".cache")
    except SpecError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    allowed_keys, literals = spec_allowlist(spec.document)

    target: Target
    if args.target == "real":
        api_key = os.environ.get("RUNPOD_API_KEY")
        handler_image = os.environ.get("CONFORMANCE_HANDLER_IMAGE")
        if not api_key or not handler_image:
            print(
                "error: --target real needs RUNPOD_API_KEY and CONFORMANCE_HANDLER_IMAGE",
                file=sys.stderr,
            )
            return 2
        target, source = RealTarget(api_key), "public Runpod API"
    else:
        handler_image = os.environ.get("CONFORMANCE_HANDLER_IMAGE", DEFAULT_EMULATOR_IMAGE)
        client = httpx.Client(base_url=args.emulator_url, timeout=150)
        target, source = EmulatorTarget(client), "serverless-emulator"

    failed = False
    for scenario in selected:
        print(f"{scenario.name} ({scenario.live_cost}) ...", flush=True)
        result = run_scenario(
            target,
            scenario,
            handler_image=handler_image,
            allowed_keys=allowed_keys,
            literals=literals,
            source=source,
        )
        passed = sum(ok for _, ok in result.checkpoints)
        if result.fixture is not None:
            path = write_fixture(raw_dir, result.fixture)
            print(f"  ok: {passed} checkpoints, {len(result.fixture['steps'])} steps -> {path}")
        else:
            failed = True
            print(f"  FAILED: {result.error}")
        for key, value in sorted(result.unlisted_literals):
            # Masked in the fixture; shown here so the closed set can be extended.
            print(f"  note: {key}={value!r} is outside its closed set (masked)")
        for failure in result.cleanup_failures:
            failed = True
            print(f"  CLEANUP FAILED, delete by hand: {failure}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

"""Conformance CLI.

    uv run python -m conformance.run --target {real,emulator} [--scenario NAME ...]
        [--include-slow] [--include-gpu] [--raw-dir DIR] [--emulator-url URL]
    uv run python -m conformance.run --promote NAME ... [--raw-dir DIR]

`--target real` reads `RUNPOD_API_KEY` and the selected worker images from the
environment (`CONFORMANCE_HANDLER_IMAGE`, `CONFORMANCE_VLLM_IMAGE` or, for load-balanced
scenarios, `CONFORMANCE_LB_HANDLER_IMAGE`). Load-balanced scenarios run only when named
with `--scenario`, and only against `--target real`. Fixtures go to
`--raw-dir` (outside the checkout). `--promote` writes fixtures to `fixtures/`.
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

from conformance.lb_scenarios import LB_SCENARIOS
from conformance.normalize import RedactionError, redact_check, spec_allowlist
from conformance.scenarios import (
    DEFAULT_LB_HANDLER_IMAGE,
    DEFAULT_VLLM_IMAGE,
    DEFAULT_VLLM_MODEL,
    SCENARIOS,
    CheckpointError,
    RawStep,
    Recorder,
    Scenario,
    ScenarioContext,
)
from conformance.targets import EmulatorTarget, RealTarget, RequestTarget, Target
from serverless_emulator.spec import SpecError, load_spec

REPO = Path(__file__).resolve().parent.parent
FIXTURES_DIR = REPO / "fixtures"
# Load-balanced scenarios run only when named: they need their own handler image.
ALL_SCENARIOS: dict[str, Scenario] = {**SCENARIOS, **LB_SCENARIOS}
DEFAULT_RAW_DIR = Path.home() / ".cache" / "serverless-emulator" / "conformance-raw"
DEFAULT_EMULATOR_URL = "http://localhost:8000"
# Any image works against the emulator; this is the local tag the README builds.
DEFAULT_EMULATOR_IMAGE = "conformance-handler:dev"


@dataclass(frozen=True)
class CleanupFailure:
    """A resource the run may have left behind. `str()` shows no real id: printed output
    can end up in transcripts, so ids go only to the 0600 file `write_cleanup_report`
    writes."""

    kind: str
    name: str  # synthetic, e.g. conformance-<scenario>[-suffix]
    reason: str
    resource_id: str | None = None

    def __str__(self) -> str:
        return f"{self.kind} {self.name}: {self.reason}"


@dataclass
class ScenarioResult:
    name: str
    fixture: dict | None = None
    error: str | None = None
    interrupted: bool = False
    checkpoints: list[tuple[str, bool]] = field(default_factory=list)
    cleanup_failures: list[CleanupFailure] = field(default_factory=list)
    unlisted_literals: set[tuple[str, str]] = field(default_factory=set)
    # Unnormalized responses, in memory only (tests inspect them); never written.
    raw_steps: list[RawStep] = field(default_factory=list)


# (kind, collection path, list response key), endpoints first: deleting an endpoint may
# remove its bound template.
_KINDS = (("endpoint", "/v2/serverless", "endpoints"), ("template", "/v2/templates", "templates"))


def _delete(target: RequestTarget, path: str) -> str | None:
    """DELETE `path`; None when gone (2xx or 404), else the reason it failed.

    A transport error (e.g. the server closed a pooled connection after a large upload)
    is retried once: httpx drops the broken connection, so the retry opens a fresh one.
    A retry after a lost response sees 404, which counts as gone.
    """
    try:
        try:
            status = target.request("management", "DELETE", path).status_code
        except httpx.TransportError:
            status = target.request("management", "DELETE", path).status_code
    except httpx.HTTPError as exc:
        return type(exc).__name__
    return None if 200 <= status < 300 or status == 404 else f"HTTP {status}"


def cleanup(target: RequestTarget, ctx: ScenarioContext, prefix: str) -> list[CleanupFailure]:
    """Delete what a scenario created; return what may remain.

    First every tracked id, endpoints then templates, newest first (404 counts as gone,
    e.g. a bound template removed with its endpoint). Then a sweep by name, for creates
    whose id the run never learned (a 2xx without an id, a timeout after sending): list
    each collection and delete untracked items whose name starts with `prefix` and is a
    name this run sent for that kind. Untracked creates the sweep did not find are
    reported.
    """
    failures: list[CleanupFailure] = []
    tracked = {resource_id for _, resource_id in ctx.created}
    swept: set[tuple[str, str]] = set()
    for kind, path, _ in _KINDS:
        for resource_kind, resource_id in reversed(ctx.created):
            if resource_kind == kind and (reason := _delete(target, f"{path}/{resource_id}")):
                name = ctx.names.get(resource_id, "(unnamed)")
                failures.append(CleanupFailure(kind, name, reason, resource_id))
    for kind, path, list_key in _KINDS:
        sent = {name for k, name in ctx.attempted if k == kind and name.startswith(prefix)}
        if not sent:
            continue
        try:
            response = target.request("management", "GET", path)
            items = response.json().get(list_key, []) if response.status_code == 200 else None
        except (httpx.HTTPError, ValueError):
            items = None
        if not isinstance(items, list):
            failures.append(CleanupFailure(kind, f"{prefix}*", "could not list for the sweep"))
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            name, resource_id = item.get("name"), item.get("id")
            if name in sent and isinstance(resource_id, str) and resource_id not in tracked:
                reason = _delete(target, f"{path}/{resource_id}")
                if reason:
                    failures.append(CleanupFailure(kind, str(name), reason, resource_id))
                else:
                    swept.add((kind, str(name)))
    for kind, name in ctx.untracked:
        if (kind, name) not in swept:
            reason = "may have been created without an id; not found by name"
            failures.append(CleanupFailure(kind, name, reason))
    return failures


def write_cleanup_report(directory: Path, failures: Sequence[CleanupFailure]) -> Path:
    """Write failures with their real ids to a new owner-only file in `directory`."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"cleanup-failures-{time.strftime('%Y%m%dT%H%M%S')}.txt"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as out:
        out.write("kind\tid\tname\treason\n")
        for f in failures:
            out.write(f"{f.kind}\t{f.resource_id or '-'}\t{f.name}\t{f.reason}\n")
    return path


def run_scenario(
    target: Target,
    scenario: Scenario,
    *,
    handler_image: str,
    allowed_keys: frozenset[str],
    literals: Mapping[str, frozenset[str]],
    source: str,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    vllm_image: str = DEFAULT_VLLM_IMAGE,
    vllm_model: str = DEFAULT_VLLM_MODEL,
    lb_handler_image: str = DEFAULT_LB_HANDLER_IMAGE,
) -> ScenarioResult:
    """Run one scenario, always cleaning up; build and check its fixture if it passed.

    `sleep` and `clock` (seconds) drive waits, poll deadlines and `elapsedMs`; an offline
    replay passes the emulator's manual clock.
    """
    recorder = Recorder(allowed_keys, literals, clock)
    ctx = ScenarioContext(
        handler_image=handler_image,
        sleep=sleep,
        clock=clock,
        vllm_image=vllm_image,
        vllm_model=vllm_model,
        lb_handler_image=lb_handler_image,
    )
    result = ScenarioResult(scenario.name)
    try:
        scenario.run(target, recorder, ctx)
    except KeyboardInterrupt:
        # Ctrl-C: still clean up (finally), and let the caller stop the run.
        result.error, result.interrupted = "interrupted", True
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
        result.cleanup_failures = cleanup(target, ctx, f"conformance-{scenario.name}")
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
        # Only scenario names, so NAME can never be a path.
        if name not in ALL_SCENARIOS:
            print(f"error: {name!r} is not a scenario", file=sys.stderr)
            return 2
        source = raw_dir / f"{name}.json"
        if not source.exists():
            print(f"error: no raw fixture {source}", file=sys.stderr)
            return 2
        fixture = json.loads(source.read_text())
        if fixture.get("scenario") != name:
            print(f"error: {source} holds a different scenario", file=sys.stderr)
            return 2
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
    parser.add_argument("--scenario", action="append", choices=sorted(ALL_SCENARIOS), default=[])
    parser.add_argument("--include-slow", action="store_true")
    parser.add_argument("--include-gpu", action="store_true")
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--emulator-url", default=DEFAULT_EMULATOR_URL)
    return parser


def _select(names: Sequence[str], include_slow: bool, include_gpu: bool) -> list[Scenario] | str:
    chosen = [ALL_SCENARIOS[n] for n in names] if names else list(SCENARIOS.values())
    slow = [s.name for s in chosen if s.slow]
    if slow and not include_slow:
        if names:
            return f"{', '.join(slow)} {'is' if len(slow) == 1 else 'are'} slow: add --include-slow"
        chosen = [s for s in chosen if not s.slow]
    gpu = [s.name for s in chosen if s.gpu]
    if gpu and not include_gpu:
        if names:
            return f"{', '.join(gpu)} requires GPU workers: add --include-gpu"
        chosen = [s for s in chosen if not s.gpu]
    return chosen


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    raw_dir: Path = args.raw_dir.expanduser().resolve()
    if raw_dir.is_relative_to(REPO):
        print(f"error: --raw-dir must be outside the checkout ({REPO})", file=sys.stderr)
        return 2
    if args.promote:
        return promote(args.promote, raw_dir)

    selected = _select(args.scenario, args.include_slow, args.include_gpu)
    if isinstance(selected, str):
        print(f"error: {selected}", file=sys.stderr)
        return 2
    lb_selected = any(s.surface == "lb" for s in selected)
    if args.target == "emulator" and lb_selected:
        print(
            "error: load-balanced scenarios replay offline (tests/conformance/test_fixtures.py)",
            file=sys.stderr,
        )
        return 2
    lb_handler_image = os.environ.get("CONFORMANCE_LB_HANDLER_IMAGE")
    if args.target == "real" and lb_selected and not lb_handler_image:
        print(
            "error: --target real with load-balanced scenarios needs CONFORMANCE_LB_HANDLER_IMAGE",
            file=sys.stderr,
        )
        return 2
    vllm_image = os.environ.get("CONFORMANCE_VLLM_IMAGE")
    if args.target == "real" and any(s.gpu for s in selected) and not vllm_image:
        print("error: --target real with openai_vllm needs CONFORMANCE_VLLM_IMAGE", file=sys.stderr)
        return 2
    vllm_model = os.environ.get("CONFORMANCE_VLLM_MODEL") or DEFAULT_VLLM_MODEL
    try:
        spec = load_spec()
    except SpecError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    allowed_keys, literals = spec_allowlist(spec.document)

    target: Target
    if args.target == "real":
        api_key = os.environ.get("RUNPOD_API_KEY")
        handler_image = os.environ.get("CONFORMANCE_HANDLER_IMAGE")
        needs_handler = any(not s.gpu and s.surface != "lb" for s in selected)
        if needs_handler and (not api_key or not handler_image):
            print(
                "error: --target real needs RUNPOD_API_KEY and CONFORMANCE_HANDLER_IMAGE",
                file=sys.stderr,
            )
            return 2
        if not api_key:
            print("error: --target real needs RUNPOD_API_KEY", file=sys.stderr)
            return 2
        handler_image = handler_image or DEFAULT_EMULATOR_IMAGE
        target, source = RealTarget(api_key), "public Runpod API"
    else:
        handler_image = os.environ.get("CONFORMANCE_HANDLER_IMAGE", DEFAULT_EMULATOR_IMAGE)
        client = httpx.Client(base_url=args.emulator_url, timeout=150)
        target, source = EmulatorTarget(client), "serverless-emulator"

    failed = False
    leftovers: list[CleanupFailure] = []
    try:
        for scenario in selected:
            print(f"{scenario.name} ({scenario.live_cost}) ...", flush=True)
            result = run_scenario(
                target,
                scenario,
                handler_image=handler_image,
                allowed_keys=allowed_keys,
                literals=literals,
                source=source,
                vllm_image=vllm_image or DEFAULT_VLLM_IMAGE,
                vllm_model=vllm_model,
                lb_handler_image=lb_handler_image or DEFAULT_LB_HANDLER_IMAGE,
            )
            leftovers += result.cleanup_failures
            passed = sum(ok for _, ok in result.checkpoints)
            if result.fixture is not None:
                path = write_fixture(raw_dir, result.fixture)
                steps = len(result.fixture["steps"])
                print(f"  ok: {passed} checkpoints, {steps} steps -> {path}")
            else:
                failed = True
                print(f"  FAILED: {result.error}")
            for key, value in sorted(result.unlisted_literals):
                # Masked in the fixture; shown here so the closed set can be extended.
                print(f"  note: {key}={value!r} is outside its closed set (masked)")
            if result.interrupted:
                break
    except KeyboardInterrupt:
        failed = True
        print("interrupted", file=sys.stderr)
    if leftovers:
        failed = True
        for failure in leftovers:
            # Synthetic names only; the ids are in the owner-only file.
            print(f"  CLEANUP FAILED, delete by hand: {failure}", file=sys.stderr)
        report = write_cleanup_report(raw_dir, leftovers)
        print(f"  ids of resources to delete: {report}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal


@dataclass(frozen=True)
class EmulatorConfig:
    api_key: str | None = None
    public_url: str | None = None
    strict: bool = True
    clock: Literal["real", "manual"] = "real"
    control_token: str | None = None
    spec_path: Path | None = None

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "EmulatorConfig":
        env = os.environ if env is None else env
        clock = env.get("EMULATOR_CLOCK", "real")
        if clock not in ("real", "manual"):
            raise ValueError(f"EMULATOR_CLOCK must be 'real' or 'manual', got {clock!r}")
        spec_path = env.get("EMULATOR_SPEC_PATH")
        return cls(
            api_key=env.get("EMULATOR_API_KEY") or None,
            public_url=env.get("EMULATOR_PUBLIC_URL") or None,
            strict=env.get("EMULATOR_STRICT", "1").strip().lower() not in ("0", "false"),
            clock=clock,
            control_token=env.get("EMULATOR_CONTROL_TOKEN") or None,
            spec_path=Path(spec_path) if spec_path else None,
        )

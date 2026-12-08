"""Validated annotation-stub configuration, shared by startup and reset."""

import os
from dataclasses import asdict, dataclass, replace


@dataclass(frozen=True)
class Config:
    latency_mode: str = "fixed"
    latency_ms: int = 150
    latency_jitter_min_ms: int = 50
    latency_jitter_max_ms: int = 250
    latency_seed: int = 20260803
    failure_every_n: int = 7
    failure_status: int = 500
    in_flight_capacity: int = 2

    def __post_init__(self):
        if self.latency_mode not in ("fixed", "jitter"):
            raise ValueError("latency_mode must be fixed or jitter")
        for name, value in asdict(self).items():
            if name != "latency_mode" and type(value) is not int:
                raise ValueError(f"{name} must be an integer")
        for name in (
            "latency_ms",
            "latency_jitter_min_ms",
            "latency_jitter_max_ms",
            "failure_every_n",
        ):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} must be non-negative")
        if self.latency_jitter_min_ms > self.latency_jitter_max_ms:
            raise ValueError("jitter minimum must not exceed maximum")
        if not 500 <= self.failure_status <= 599:
            raise ValueError("failure_status must be a 5xx status")
        if self.in_flight_capacity < 1:
            raise ValueError("in_flight_capacity must be positive")

    def patch(self, values: dict) -> "Config":
        """Validate the entire replacement before changing live state."""
        if not isinstance(values, dict) or values.keys() - asdict(self).keys():
            raise ValueError("reset expects an object containing only configuration fields")
        return replace(self, **values)

    @classmethod
    def from_env(cls) -> "Config":
        values = {}
        for name in asdict(cls()):
            value = os.getenv(f"STUB_{name.upper()}")
            if value is not None:
                values[name] = value if name == "latency_mode" else int(value)
        return cls(**values)

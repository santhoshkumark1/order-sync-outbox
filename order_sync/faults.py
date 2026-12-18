"""Deterministic fault injection used by the demo and the tests."""

from __future__ import annotations

from dataclasses import dataclass, field


class SimulatedCrash(RuntimeError):
    """Stands in for a process dying (OOM kill, deploy, power loss)."""


@dataclass
class Faults:
    """Named crash points, each armed for a number of hits.

    ``arm("relay.after_deliver")`` makes the next pass through that point
    raise ``SimulatedCrash``. Code under test calls ``maybe_crash(point)``.
    """

    armed: dict[str, int] = field(default_factory=dict)
    hits: dict[str, int] = field(default_factory=dict)

    def arm(self, point: str, times: int = 1) -> None:
        self.armed[point] = self.armed.get(point, 0) + times

    def maybe_crash(self, point: str) -> None:
        if self.armed.get(point, 0) > 0:
            self.armed[point] -= 1
            self.hits[point] = self.hits.get(point, 0) + 1
            raise SimulatedCrash(f"simulated crash at {point}")


NO_FAULTS = Faults()

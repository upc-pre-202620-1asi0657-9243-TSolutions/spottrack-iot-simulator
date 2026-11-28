"""Occupancy readings sampled from each sensor (Iteration 4, DDR-10).

A sensor is sampled periodically and reports whether its machine is free or
occupied. Most samples repeat the previous state; only the transitions carry
information, which is what StateTransitionFilter keeps.
"""

import random
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional

from model.signal import Signal, SignalDurationConfig

FREE = "free"
OCCUPIED = "occupied"


@dataclass(frozen=True)
class OccupancyReading:
    """One sample of a sensor: its state and, when occupied, the usage it reports."""
    device_id: str
    state: str
    duration_ms: int
    timestamp: str

    @property
    def occupied(self) -> bool:
        return self.state == OCCUPIED

    def to_signal(self) -> Signal:
        """Telemetry message for the backend: the same ACTIVATED signal as before (contract unchanged)."""
        return Signal(device_id=self.device_id, signal_type="ACTIVATED",
                      duration_ms=self.duration_ms, timestamp=self.timestamp)

    def to_dict(self) -> dict:
        return {"deviceId": self.device_id, "state": self.state,
                "durationMs": self.duration_ms, "timestamp": self.timestamp}


class OccupancySampler:
    """Simulates the sensor sampling: each sample keeps the device's state or flips it."""

    def __init__(self, duration_config: SignalDurationConfig, change_probability: float = 0.3,
                 rng: Optional[random.Random] = None):
        if not 0.0 <= change_probability <= 1.0:
            raise ValueError("change_probability must be between 0 and 1")
        self._duration_config = duration_config
        self._change_probability = change_probability
        self._rng = rng or random.Random()
        self._states: Dict[str, str] = {}

    @property
    def change_probability(self) -> float:
        return self._change_probability

    def sample(self, device_ids: List[str], device_id: Optional[str] = None,
               state: Optional[str] = None) -> OccupancyReading:
        if device_id is None:
            if not device_ids:
                raise ValueError("No sensors loaded to sample")
            device_id = self._rng.choice(device_ids)
        if state is None:
            current = self._states.get(device_id, FREE)
            if self._rng.random() < self._change_probability:
                state = OCCUPIED if current == FREE else FREE
            else:
                state = current
        elif state not in (FREE, OCCUPIED):
            raise ValueError(f"state must be '{FREE}' or '{OCCUPIED}'")
        self._states[device_id] = state
        duration_ms = 0
        if state == OCCUPIED:
            duration_ms = self._rng.randint(self._duration_config.min_duration_ms,
                                            self._duration_config.max_duration_ms)
        return OccupancyReading(device_id=device_id, state=state, duration_ms=duration_ms,
                                timestamp=datetime.now(timezone.utc).isoformat())

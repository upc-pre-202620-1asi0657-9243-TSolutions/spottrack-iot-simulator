"""Manage Sampling Rate (Iteration 4, DDR-10).

RateControlledTelemetryPublisher wraps the MQTT publisher. Every occupancy
reading goes through two gates before anything reaches the broker:

1. StateTransitionFilter: a reading that does not change the sensor's last
   published state (free/occupied) is dropped.
2. Per-sensor minimum window: a transition that arrives less than
   `min_window_ms` after that sensor's previous publication is dropped.

A transition to occupied is published as the usual ACTIVATED signal, so the
message the backend receives does not change. A transition to free updates the
sensor's state but sends nothing: the telemetry contract has no "free" message.
Heartbeats bypass both gates and keep their own interval.
"""

import logging
import threading
import time
from collections import deque
from typing import Callable, Dict, Iterable, List, Optional

from interfaces.mqtt_publisher import MqttPublisher
from model.occupancy import OccupancyReading
from model.state_transition_filter import StateTransitionFilter

logger = logging.getLogger(__name__)

RECENT_READINGS_SIZE = 50

PUBLISHED = "published"
STATE_CHANGED = "state-changed"
SUPPRESSED_BY_FILTER = "suppressed-by-filter"
SUPPRESSED_BY_WINDOW = "suppressed-by-window"


class MinimumPublishWindow:
    """Minimum time between two publications of the same sensor."""

    def __init__(self, min_window_ms: int, clock: Callable[[], float] = time.monotonic):
        if min_window_ms < 0:
            raise ValueError("min_window_ms must be >= 0")
        self._min_window_ms = min_window_ms
        self._clock = clock
        self._lock = threading.Lock()
        self._last_publish: Dict[str, float] = {}

    @property
    def min_window_ms(self) -> int:
        return self._min_window_ms

    def allows(self, device_id: str) -> bool:
        with self._lock:
            last = self._last_publish.get(device_id)
        return last is None or (self._clock() - last) * 1000 >= self._min_window_ms

    def remaining_ms(self, device_id: str) -> int:
        with self._lock:
            last = self._last_publish.get(device_id)
        if last is None:
            return 0
        return max(0, round(self._min_window_ms - (self._clock() - last) * 1000))

    def record(self, device_id: str):
        with self._lock:
            self._last_publish[device_id] = self._clock()

    def forget(self, device_id: str):
        with self._lock:
            self._last_publish.pop(device_id, None)


class RateControlledTelemetryPublisher:
    """Filter + window in front of MqttPublisher; delegates everything else to it."""

    def __init__(self, inner: MqttPublisher, min_window_ms: int = 0,
                 state_filter: Optional[StateTransitionFilter] = None,
                 clock: Callable[[], float] = time.monotonic):
        self._inner = inner
        self._filter = state_filter or StateTransitionFilter()
        self._window = MinimumPublishWindow(min_window_ms, clock)
        self._lock = threading.Lock()
        self._readings = 0
        self._state_changes = 0
        self._published = 0
        self._suppressed_by_filter = 0
        self._suppressed_by_window = 0
        self._per_device: Dict[str, Dict[str, int]] = {}
        self._recent: deque = deque(maxlen=RECENT_READINGS_SIZE)

    # ---------- telemetry ----------

    def publish_reading(self, reading: OccupancyReading) -> dict:
        """Runs one reading through the filter and the window. Returns the decision."""
        device_id = reading.device_id
        signal_record = None
        # check-and-commit under one lock: the loop and /emit can publish at the same time
        with self._lock:
            if not self._filter.is_transition(device_id, reading.state):
                decision = SUPPRESSED_BY_FILTER
            elif not self._window.allows(device_id):
                decision = SUPPRESSED_BY_WINDOW
            else:
                decision = PUBLISHED if reading.occupied else STATE_CHANGED
            remaining_ms = self._window.remaining_ms(device_id) if decision == SUPPRESSED_BY_WINDOW else None
            if decision in (PUBLISHED, STATE_CHANGED):
                self._filter.commit(device_id, reading.state)
                self._window.record(device_id)

        if decision == PUBLISHED:
            signal_record = self._inner.publish_signal(reading.to_signal())

        record = {
            **reading.to_dict(),
            "decision": decision,
            "windowRemainingMs": remaining_ms,
            "signal": signal_record,
        }
        with self._lock:
            self._readings += 1
            counters = self._per_device.setdefault(device_id, {
                "readings": 0, "stateChanges": 0, "published": 0,
                "suppressedByFilter": 0, "suppressedByWindow": 0})
            counters["readings"] += 1
            if decision in (PUBLISHED, STATE_CHANGED):
                self._state_changes += 1
                counters["stateChanges"] += 1
            if decision == PUBLISHED:
                self._published += 1
                counters["published"] += 1
            elif decision == SUPPRESSED_BY_FILTER:
                self._suppressed_by_filter += 1
                counters["suppressedByFilter"] += 1
            elif decision == SUPPRESSED_BY_WINDOW:
                self._suppressed_by_window += 1
                counters["suppressedByWindow"] += 1
            self._recent.appendleft(record)

        if decision == SUPPRESSED_BY_FILTER:
            logger.debug("Reading suppressed (no state change): %s still %s", device_id, reading.state)
        elif decision == SUPPRESSED_BY_WINDOW:
            logger.info("Reading suppressed (window, %sms left): %s -> %s", remaining_ms, device_id, reading.state)
        elif decision == STATE_CHANGED:
            logger.info("State change: %s -> %s (no telemetry message for free)", device_id, reading.state)
        return record

    def rate_stats(self) -> dict:
        with self._lock:
            return {
                "minWindowMs": self._window.min_window_ms,
                "readings": self._readings,
                "stateChanges": self._state_changes,
                "published": self._published,
                "suppressedByFilter": self._suppressed_by_filter,
                "suppressedByWindow": self._suppressed_by_window,
                "lastPublishedState": self._filter.snapshot(),
                "perDevice": {d: dict(c) for d, c in self._per_device.items()},
            }

    def recent_readings(self, limit: int = 10) -> List[dict]:
        with self._lock:
            return [dict(r) for r in list(self._recent)[:limit]]

    # ---------- delegated to the MQTT publisher ----------

    def connect(self):
        self._inner.connect()

    def disconnect(self):
        self._inner.disconnect()

    def set_devices(self, device_ids: Iterable[str]):
        wanted = set(device_ids)
        with self._lock:
            for device_id in set(self._filter.snapshot()) - wanted:
                self._filter.forget(device_id)
                self._window.forget(device_id)
        self._inner.set_devices(wanted)

    def set_credentials(self, device_id: str, username: str, password: str, profile: Optional[str] = None):
        self._inner.set_credentials(device_id, username, password, profile)

    def forget_credentials(self, device_ids: Iterable[str]):
        self._inner.forget_credentials(device_ids)

    def publish_heartbeat(self, device_id: str) -> bool:
        """Heartbeats are not rate-controlled: the backend's connection detection relies on them."""
        return self._inner.publish_heartbeat(device_id)

    @property
    def is_connected(self) -> bool:
        return self._inner.is_connected

    def stats(self) -> dict:
        return self._inner.stats()

    def recent_signals(self, limit: int = 10) -> List[dict]:
        return self._inner.recent_signals(limit)

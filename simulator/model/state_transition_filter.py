"""State-Change Data Filtering (Iteration 4, DDR-10)."""

import threading
from typing import Dict, Optional


class StateTransitionFilter:
    """Remembers the last published state of each sensor (free/occupied) and lets
    through only the readings that change it.

    `is_transition` only asks; `commit` records the state once the reading was
    actually published, so a reading held back by the rate window is still a
    transition the next time it is sampled.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._last_published: Dict[str, str] = {}

    def is_transition(self, device_id: str, state: str) -> bool:
        with self._lock:
            return self._last_published.get(device_id) != state

    def commit(self, device_id: str, state: str):
        with self._lock:
            self._last_published[device_id] = state

    def last_state(self, device_id: str) -> Optional[str]:
        with self._lock:
            return self._last_published.get(device_id)

    def snapshot(self) -> Dict[str, str]:
        with self._lock:
            return dict(self._last_published)

    def forget(self, device_id: str):
        with self._lock:
            self._last_published.pop(device_id, None)

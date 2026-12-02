"""Polls the backend's simulation feed and keeps the loaded devices in sync with it."""

import logging
import threading
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

import requests

from model.simulation_feed import FeedDevice, FeedDiff, FeedError, diff_feed, parse_feed

logger = logging.getLogger(__name__)

TOKEN_HEADER = "X-Simulator-Token"


class SimulationFeedSource:
    """Device source driven by the backend: GET <feed_url> every `poll_seconds`.

    `publisher` needs set_credentials/forget_credentials (RateControlledTelemetryPublisher
    or MqttPublisher). `on_devices(ids)` receives the full device list after every change
    and is expected to load it (SimulatorApi opens/closes the MQTT connections there).
    A failed poll (network, 401, 503, malformed body) keeps the current devices.
    """

    def __init__(self, feed_url: str, token: str, publisher, poll_seconds: float = 30,
                 http=requests, timeout: float = 10):
        if not feed_url or not token:
            raise ValueError("the simulation feed needs a url and a token")
        if poll_seconds <= 0:
            raise ValueError("poll_seconds must be > 0")
        self._url = feed_url
        self._token = token
        self._publisher = publisher
        self._poll_seconds = poll_seconds
        self._http = http
        self._timeout = timeout
        self._lock = threading.Lock()
        self._devices: Dict[str, FeedDevice] = {}
        self._on_devices: Optional[Callable[[List[str]], None]] = None
        self._stop = threading.Event()
        self._last_poll_at: Optional[str] = None
        self._last_error: Optional[str] = None
        self._polls = 0

    @property
    def url(self) -> str:
        return self._url

    # ---------- feed ----------

    def fetch(self) -> Dict[str, FeedDevice]:
        try:
            response = self._http.get(self._url, headers={TOKEN_HEADER: self._token,
                                                          "Accept": "application/json"},
                                      timeout=self._timeout)
        except requests.RequestException as e:
            raise FeedError(f"cannot reach the simulation feed: {e}") from None
        if response.status_code == 401:
            raise FeedError("simulation feed rejected the token (401): check SIMULATOR_API_TOKEN")
        if response.status_code == 503:
            raise FeedError("simulation feed not configured on the backend (503)")
        if response.status_code != 200:
            raise FeedError(f"simulation feed answered HTTP {response.status_code}")
        try:
            body = response.json()
        except ValueError:
            raise FeedError("simulation feed did not answer JSON") from None
        return parse_feed(body)

    def refresh(self) -> FeedDiff:
        """One poll: fetch, diff against the loaded devices and apply the difference."""
        try:
            wanted = self.fetch()
        except FeedError as e:
            with self._lock:
                self._last_error = str(e)
                self._last_poll_at = _now()
                self._polls += 1
            raise
        with self._lock:
            diff = diff_feed(self._devices, wanted)
            self._devices = wanted
            self._last_error = None
            self._last_poll_at = _now()
            self._polls += 1
            on_devices = self._on_devices
        if diff.empty:
            return diff
        for device in diff.added + diff.changed:
            self._publisher.set_credentials(device.device_id, device.username, device.password, device.profile)
        if on_devices is not None:
            on_devices(sorted(wanted))
        if diff.removed:
            self._publisher.forget_credentials(diff.removed)
        logger.info("Simulation feed: %d device(s) (+%d added, -%d removed, %d changed)",
                    len(wanted), len(diff.added), len(diff.removed), len(diff.changed))
        return diff

    # ---------- polling ----------

    def start(self, on_devices: Callable[[List[str]], None]):
        with self._lock:
            self._on_devices = on_devices
        threading.Thread(target=self._poll_loop, name="simulation-feed", daemon=True).start()
        logger.info("Polling the simulation feed %s every %ss", self._url, self._poll_seconds)

    def stop(self):
        self._stop.set()

    def _poll_loop(self):
        while not self._stop.is_set():
            try:
                self.refresh()
            except FeedError as e:
                logger.error("Simulation feed poll failed, keeping %d device(s): %s", len(self._devices), e)
            except Exception as e:  # the poller must never die
                logger.exception("Simulation feed poll error: %s", e)
            self._stop.wait(self._poll_seconds)

    def stats(self) -> dict:
        with self._lock:
            return {
                "url": self._url,
                "pollSeconds": self._poll_seconds,
                "polls": self._polls,
                "lastPollAt": self._last_poll_at,
                "lastError": self._last_error,
                "deviceCount": len(self._devices),
                "profiles": {d: dev.profile for d, dev in self._devices.items()},
            }


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()

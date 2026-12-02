"""Simulation feed of the SpotTrack backend.

GET /api/v1/monitoring/simulation/devices (header X-Simulator-Token) lists the
sensors of every gym where an admin enabled "simulated traffic":

    [{"deviceId": "...", "username": "...", "password": "...",
      "payloadProfile": "default" | "compact-emulator"}]

The simulator polls it and keeps one MQTT connection per listed device: new
entries connect, missing ones disconnect, entries whose credentials or profile
changed reconnect. Passwords are never logged nor shown in a repr.
"""

from dataclasses import dataclass, field
from typing import Dict, List, NamedTuple

from model.payload_profiles import SUPPORTED_PROFILES


class FeedError(ValueError):
    """The feed answer cannot be used: the current devices are kept as they are."""


@dataclass(frozen=True)
class FeedDevice:
    device_id: str
    username: str
    password: str = field(repr=False)
    profile: str


def _text(entry: dict, name: str, index: int) -> str:
    value = entry.get(name)
    if not isinstance(value, str) or not value.strip():
        raise FeedError(f"feed entry {index}: field '{name}' is missing or not a non-blank string")
    return value


def parse_feed(data) -> Dict[str, FeedDevice]:
    """Validates the feed body (already JSON-decoded). Returns {deviceId: FeedDevice}.

    An invalid body raises FeedError as a whole: applying half a feed would
    disconnect devices that are still enabled.
    """
    if not isinstance(data, list):
        raise FeedError("feed must be a JSON array")
    devices: Dict[str, FeedDevice] = {}
    for index, entry in enumerate(data):
        if not isinstance(entry, dict):
            raise FeedError(f"feed entry {index} is not a JSON object")
        device_id = _text(entry, "deviceId", index)
        username = _text(entry, "username", index)
        password = _text(entry, "password", index)
        profile = entry.get("payloadProfile") or "default"
        if profile not in SUPPORTED_PROFILES:
            raise FeedError(f"feed entry {index} ({device_id}): unsupported payload profile '{profile}'")
        if device_id in devices:
            raise FeedError(f"feed lists device {device_id} more than once")
        devices[device_id] = FeedDevice(device_id, username, password, profile)
    return devices


class FeedDiff(NamedTuple):
    added: List[FeedDevice]
    removed: List[str]
    changed: List[FeedDevice]

    @property
    def empty(self) -> bool:
        return not (self.added or self.removed or self.changed)


def diff_feed(current: Dict[str, FeedDevice], wanted: Dict[str, FeedDevice]) -> FeedDiff:
    """What has to change to go from the loaded devices to the ones in the feed."""
    added = [wanted[d] for d in sorted(set(wanted) - set(current))]
    removed = sorted(set(current) - set(wanted))
    changed = [wanted[d] for d in sorted(set(wanted) & set(current)) if wanted[d] != current[d]]
    return FeedDiff(added, removed, changed)

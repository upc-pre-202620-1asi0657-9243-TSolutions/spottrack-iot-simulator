"""One-shot test client: acts as a single device and publishes one signal straight to the broker.

It skips the simulator API, the occupancy model and the rate control, so a signal can be sent
on demand to check the whole chain (device -> load balancer -> broker -> backend) or to probe
the broker's rules (wrong password, another device's topic, a malformed payload).
"""

import json
import ssl
from dataclasses import dataclass, field
from typing import Dict, Optional

from model.payload_profiles import DEFAULT_PROFILE, heartbeat_payload, signal_payload
from model.signal import Signal
from model.simulation_feed import FeedDevice

KINDS = ("motion", "heartbeat")


@dataclass(frozen=True)
class SendResult:
    topic: str
    payload: str
    connected: bool
    connect_reason: str
    published: bool
    publish_reason: str = ""
    details: Dict[str, str] = field(default_factory=dict)


def build_message(device_id: str, kind: str, duration_ms: int, profile: str,
                  topic_prefix: str, topic_device: Optional[str] = None,
                  raw_payload: Optional[str] = None) -> tuple:
    """Topic and body to publish. topic_device sends on another device's topic (ACL test)."""
    target = topic_device or device_id
    if kind not in KINDS:
        raise ValueError(f"unknown signal kind '{kind}', expected one of {', '.join(KINDS)}")
    if kind == "heartbeat":
        topic = f"{topic_prefix}/{target}/heartbeat"
        body = heartbeat_payload(device_id, Signal.create(device_id, 0).timestamp, profile)
    else:
        if duration_ms <= 0:
            raise ValueError("duration must be greater than zero")
        topic = f"{topic_prefix}/{target}/signal"
        body = signal_payload(Signal.create(device_id, duration_ms), profile)
    payload = raw_payload if raw_payload is not None else json.dumps(body)
    return topic, payload


def pick_device(devices: Dict[str, FeedDevice], device_id: Optional[str]) -> FeedDevice:
    """Device from the simulation feed: the requested one, or the first listed."""
    if not devices:
        raise ValueError("the simulation feed lists no devices (is simulated traffic enabled for a gym?)")
    if device_id is None:
        return devices[sorted(devices)[0]]
    if device_id not in devices:
        raise ValueError(f"device {device_id} is not in the simulation feed")
    return devices[device_id]


def publish_once(host: str, port: int, username: Optional[str], password: Optional[str],
                 ca_cert: Optional[str], client_id: str, topic: str, payload: str,
                 timeout: float = 10.0) -> SendResult:
    """Connects with MQTT 5 so the broker's PUBACK reason (e.g. Not authorized) is visible."""
    import threading
    import paho.mqtt.client as mqtt

    state = {"connect": None, "puback": None}
    connected = threading.Event()
    acked = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties=None):
        state["connect"] = reason_code
        connected.set()

    def on_publish(client, userdata, mid, reason_code=None, properties=None):
        state["puback"] = reason_code
        acked.set()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5)
    if username:
        client.username_pw_set(username, password)
    if ca_cert:
        client.tls_set(ca_certs=ca_cert, tls_version=ssl.PROTOCOL_TLS_CLIENT)
    client.on_connect = on_connect
    client.on_publish = on_publish
    client.connect(host, port, keepalive=30)
    client.loop_start()
    try:
        if not connected.wait(timeout):
            return SendResult(topic, payload, False, "no CONNACK (timeout)", False)
        reason = state["connect"]
        if getattr(reason, "is_failure", False):
            return SendResult(topic, payload, False, str(reason), False)
        client.publish(topic, payload, qos=1)
        if not acked.wait(timeout):
            return SendResult(topic, payload, True, str(reason), False, "no PUBACK (timeout)")
        puback = state["puback"]
        ok = not getattr(puback, "is_failure", False)
        return SendResult(topic, payload, True, str(reason), ok, str(puback) if puback is not None else "Success")
    finally:
        client.loop_stop()
        client.disconnect()

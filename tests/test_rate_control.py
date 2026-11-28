import os
import random
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))

from interfaces.rate_controlled_publisher import (  # noqa: E402
    PUBLISHED, STATE_CHANGED, SUPPRESSED_BY_FILTER, SUPPRESSED_BY_WINDOW,
    MinimumPublishWindow, RateControlledTelemetryPublisher)
from model.occupancy import FREE, OCCUPIED, OccupancyReading, OccupancySampler  # noqa: E402
from model.payload_profiles import signal_payload  # noqa: E402
from model.signal import SignalDurationConfig  # noqa: E402
from model.state_transition_filter import StateTransitionFilter  # noqa: E402

TS = "2026-11-28T12:00:00+00:00"


def reading(state, device_id="dev-1", duration_ms=600000):
    return OccupancyReading(device_id=device_id, state=state,
                            duration_ms=duration_ms if state == OCCUPIED else 0, timestamp=TS)


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance_ms(self, ms):
        self.now += ms / 1000


class FakeMqttPublisher:
    """Records what would reach the broker."""

    def __init__(self):
        self.signals = []
        self.heartbeats = []
        self.devices = None

    def publish_signal(self, signal):
        self.signals.append(signal)
        return {"deviceId": signal.device_id, "accepted": True, "delivered": False}

    def publish_heartbeat(self, device_id):
        self.heartbeats.append(device_id)
        return True

    def set_devices(self, device_ids):
        self.devices = set(device_ids)


class StateTransitionFilterTest(unittest.TestCase):

    def test_first_reading_of_a_sensor_is_a_transition(self):
        self.assertTrue(StateTransitionFilter().is_transition("dev-1", OCCUPIED))

    def test_reading_with_the_last_published_state_is_not_a_transition(self):
        f = StateTransitionFilter()
        f.commit("dev-1", OCCUPIED)
        self.assertFalse(f.is_transition("dev-1", OCCUPIED))
        self.assertTrue(f.is_transition("dev-1", FREE))

    def test_state_is_kept_per_sensor(self):
        f = StateTransitionFilter()
        f.commit("dev-1", OCCUPIED)
        self.assertTrue(f.is_transition("dev-2", OCCUPIED))
        self.assertEqual({"dev-1": OCCUPIED}, f.snapshot())

    def test_without_commit_the_state_does_not_change(self):
        f = StateTransitionFilter()
        f.is_transition("dev-1", OCCUPIED)
        self.assertIsNone(f.last_state("dev-1"))


class MinimumPublishWindowTest(unittest.TestCase):

    def setUp(self):
        self.clock = FakeClock()
        self.window = MinimumPublishWindow(5000, self.clock)

    def test_sensor_never_published_is_allowed(self):
        self.assertTrue(self.window.allows("dev-1"))
        self.assertEqual(0, self.window.remaining_ms("dev-1"))

    def test_blocks_until_the_window_has_passed(self):
        self.window.record("dev-1")
        self.clock.advance_ms(4999)
        self.assertFalse(self.window.allows("dev-1"))
        self.assertEqual(1, self.window.remaining_ms("dev-1"))
        self.clock.advance_ms(1)
        self.assertTrue(self.window.allows("dev-1"))

    def test_window_is_per_sensor(self):
        self.window.record("dev-1")
        self.assertTrue(self.window.allows("dev-2"))

    def test_zero_window_never_blocks(self):
        window = MinimumPublishWindow(0, self.clock)
        window.record("dev-1")
        self.assertTrue(window.allows("dev-1"))

    def test_negative_window_is_rejected(self):
        with self.assertRaises(ValueError):
            MinimumPublishWindow(-1)


class RateControlledTelemetryPublisherTest(unittest.TestCase):

    def setUp(self):
        self.clock = FakeClock()
        self.mqtt = FakeMqttPublisher()
        self.publisher = RateControlledTelemetryPublisher(self.mqtt, min_window_ms=5000, clock=self.clock)

    def publish(self, state, device_id="dev-1", after_ms=6000):
        self.clock.advance_ms(after_ms)
        return self.publisher.publish_reading(reading(state, device_id))["decision"]

    def test_readings_without_state_change_are_suppressed(self):
        decisions = [self.publish(OCCUPIED) for _ in range(5)]
        self.assertEqual([PUBLISHED] + [SUPPRESSED_BY_FILTER] * 4, decisions)
        self.assertEqual(1, len(self.mqtt.signals))

    def test_transition_inside_the_window_is_suppressed_and_retried_later(self):
        self.assertEqual(PUBLISHED, self.publish(OCCUPIED))
        self.assertEqual(SUPPRESSED_BY_WINDOW, self.publish(FREE, after_ms=1000))
        # the state was not committed, so the same reading is still a transition later
        self.assertEqual(STATE_CHANGED, self.publish(FREE, after_ms=5000))
        self.assertEqual(SUPPRESSED_BY_FILTER, self.publish(FREE))

    def test_only_transitions_to_occupied_reach_the_broker(self):
        self.publish(OCCUPIED)
        self.publish(FREE)
        self.publish(OCCUPIED)
        self.assertEqual(2, len(self.mqtt.signals))
        self.assertEqual(2, self.publisher.rate_stats()["published"])
        self.assertEqual(3, self.publisher.rate_stats()["stateChanges"])

    def test_published_message_keeps_the_telemetry_contract(self):
        self.publish(OCCUPIED)
        self.assertEqual(
            {"deviceId": "dev-1", "signalType": "ACTIVATED", "durationMs": 600000, "timestamp": TS},
            signal_payload(self.mqtt.signals[0]))

    def test_heartbeats_are_not_rate_controlled(self):
        self.publish(OCCUPIED)
        for _ in range(3):
            self.assertTrue(self.publisher.publish_heartbeat("dev-1"))
        self.assertEqual(["dev-1"] * 3, self.mqtt.heartbeats)

    def test_counters(self):
        self.publish(OCCUPIED)                    # published
        self.publish(OCCUPIED, after_ms=100)      # filter
        self.publish(FREE, after_ms=100)          # window
        self.publish(OCCUPIED, device_id="dev-2")  # published
        stats = self.publisher.rate_stats()
        self.assertEqual(4, stats["readings"])
        self.assertEqual(2, stats["published"])
        self.assertEqual(1, stats["suppressedByFilter"])
        self.assertEqual(1, stats["suppressedByWindow"])
        self.assertEqual(5000, stats["minWindowMs"])
        self.assertEqual({"dev-1": OCCUPIED, "dev-2": OCCUPIED}, stats["lastPublishedState"])
        self.assertEqual({"readings": 3, "stateChanges": 1, "published": 1,
                          "suppressedByFilter": 1, "suppressedByWindow": 1}, stats["perDevice"]["dev-1"])
        self.assertEqual(SUPPRESSED_BY_WINDOW, self.publisher.recent_readings(4)[1]["decision"])

    def test_removed_devices_lose_their_state(self):
        self.publish(OCCUPIED)
        self.publisher.set_devices(["dev-2"])
        self.assertEqual({"dev-2"}, self.mqtt.devices)
        self.assertEqual(PUBLISHED, self.publish(OCCUPIED, after_ms=0))


class OccupancySamplerTest(unittest.TestCase):

    def sampler(self, probability):
        return OccupancySampler(SignalDurationConfig(1000, 2000), probability, random.Random(7))

    def test_zero_probability_repeats_the_state(self):
        s = self.sampler(0.0)
        self.assertEqual({FREE}, {s.sample(["dev-1"]).state for _ in range(20)})

    def test_probability_one_flips_every_sample(self):
        s = self.sampler(1.0)
        self.assertEqual([OCCUPIED, FREE, OCCUPIED], [s.sample(["dev-1"]).state for _ in range(3)])

    def test_occupied_readings_carry_a_duration(self):
        r = self.sampler(0.0).sample(["dev-1"], state=OCCUPIED)
        self.assertTrue(1000 <= r.duration_ms <= 2000)
        self.assertEqual("ACTIVATED", r.to_signal().signal_type)

    def test_invalid_probability_is_rejected(self):
        with self.assertRaises(ValueError):
            self.sampler(1.5)


if __name__ == "__main__":
    unittest.main()

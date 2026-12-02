import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))

import cli  # noqa: E402
from interfaces.signal_sender import build_message, pick_device  # noqa: E402
from model.simulation_feed import FeedDevice  # noqa: E402


class BuildMessageTest(unittest.TestCase):

    def test_motion_in_default_profile_carries_the_duration(self):
        topic, payload = build_message("dev-1", "motion", 600_000, "default", "sensors")
        body = json.loads(payload)
        self.assertEqual(topic, "sensors/dev-1/signal")
        self.assertEqual(body["deviceId"], "dev-1")
        self.assertEqual(body["signalType"], "ACTIVATED")
        self.assertEqual(body["durationMs"], 600_000)

    def test_motion_in_compact_profile(self):
        _, payload = build_message("dev-1", "motion", 120_000, "compact-emulator", "sensors")
        body = json.loads(payload)
        self.assertEqual((body["dev"], body["sig"], body["dur"]), ("dev-1", "mv", 120))

    def test_heartbeat_goes_to_the_heartbeat_topic(self):
        topic, payload = build_message("dev-1", "heartbeat", 0, "default", "sensors")
        self.assertEqual(topic, "sensors/dev-1/heartbeat")
        self.assertEqual(json.loads(payload)["deviceId"], "dev-1")

    def test_topic_device_targets_another_devices_topic_with_own_identity(self):
        topic, payload = build_message("dev-1", "motion", 60_000, "default", "sensors", topic_device="dev-2")
        self.assertEqual(topic, "sensors/dev-2/signal")
        self.assertEqual(json.loads(payload)["deviceId"], "dev-1")

    def test_raw_payload_is_sent_as_is(self):
        _, payload = build_message("dev-1", "motion", 60_000, "default", "sensors", raw_payload="{not json")
        self.assertEqual(payload, "{not json")

    def test_rejects_unknown_kind_and_empty_duration(self):
        with self.assertRaises(ValueError):
            build_message("dev-1", "free", 60_000, "default", "sensors")
        with self.assertRaises(ValueError):
            build_message("dev-1", "motion", 0, "default", "sensors")


class PickDeviceTest(unittest.TestCase):

    def setUp(self):
        self.devices = {
            "b": FeedDevice("b", "b", "pb", "default"),
            "a": FeedDevice("a", "a", "pa", "compact-emulator"),
        }

    def test_first_device_when_none_requested(self):
        self.assertEqual(pick_device(self.devices, None).device_id, "a")

    def test_requested_device(self):
        self.assertEqual(pick_device(self.devices, "b").password, "pb")

    def test_unknown_or_empty_feed_is_an_error(self):
        with self.assertRaises(ValueError):
            pick_device(self.devices, "zzz")
        with self.assertRaises(ValueError):
            pick_device({}, None)


class SendCommandTest(unittest.TestCase):

    def test_needs_a_login_or_the_feed(self):
        with mock.patch.object(sys, "stderr"), self.assertRaises(SystemExit) as exit_:
            cli.main(["send", "--feed-url", "", "--token", ""])
        self.assertEqual(exit_.exception.code, 2)

    def test_publishes_with_the_feed_device_and_its_profile(self):
        feed = {"d1": FeedDevice("d1", "d1", "secret", "compact-emulator")}
        result = mock.Mock(connected=True, published=True, topic="t", payload="p", publish_reason="Success")
        with mock.patch("interfaces.simulation_feed_source.SimulationFeedSource.fetch", return_value=feed), \
                mock.patch("interfaces.signal_sender.publish_once", return_value=result) as publish, \
                mock.patch("builtins.print"):
            cli.main(["send", "--feed-url", "https://x/feed", "--token", "tok", "--mqtt-host", "lb"])
        host, port, user, password, _, _, topic, payload = publish.call_args.args
        self.assertEqual((host, user, password, topic), ("lb", "d1", "secret", "sensors/d1/signal"))
        self.assertEqual(json.loads(payload)["sig"], "mv")

    def test_refused_connection_exits_with_1(self):
        result = mock.Mock(connected=False, connect_reason="Not authorized", topic="t", payload="p")
        with mock.patch("interfaces.signal_sender.publish_once", return_value=result), \
                mock.patch("builtins.print"), self.assertRaises(SystemExit) as exit_:
            cli.main(["send", "--username", "d1", "--password", "x", "--wrong-password"])
        self.assertEqual(exit_.exception.code, 1)


if __name__ == "__main__":
    unittest.main()

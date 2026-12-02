import base64
import contextlib
import io
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))

import paho.mqtt.client as mqtt  # noqa: E402
import requests  # noqa: E402

import cli  # noqa: E402
from interfaces.mqtt_publisher import QOS, MqttPublisher  # noqa: E402
from interfaces.simulation_feed_source import TOKEN_HEADER, SimulationFeedSource  # noqa: E402
from model.signal import Signal  # noqa: E402
from model.simulation_feed import FeedDevice, FeedError, diff_feed, parse_feed  # noqa: E402

URL = "https://backend.test/api/v1/monitoring/simulation/devices"


def entry(device_id, password="pw", profile="default", username=None):
    return {"deviceId": device_id, "username": username or f"user-{device_id}",
            "password": password, "payloadProfile": profile}


class ParseFeedTest(unittest.TestCase):

    def test_valid_feed(self):
        devices = parse_feed([entry("A"), entry("B", profile="compact-emulator")])
        self.assertEqual(["A", "B"], sorted(devices))
        self.assertEqual(FeedDevice("B", "user-B", "pw", "compact-emulator"), devices["B"])

    def test_empty_feed_means_no_devices(self):
        self.assertEqual({}, parse_feed([]))

    def test_missing_profile_defaults(self):
        data = entry("A")
        del data["payloadProfile"]
        self.assertEqual("default", parse_feed([data])["A"].profile)

    def test_invalid_bodies_are_rejected_as_a_whole(self):
        cases = {
            "not a list": {"deviceId": "A"},
            "entry not an object": ["A"],
            "missing password": [{"deviceId": "A", "username": "u"}],
            "blank username": [entry("A", username=" ")],
            "unknown profile": [entry("A", profile="vendor-x")],
            "duplicated device": [entry("A"), entry("A")],
        }
        for name, body in cases.items():
            with self.subTest(name), self.assertRaises(FeedError):
                parse_feed(body)

    def test_password_is_not_in_the_repr(self):
        self.assertNotIn("s3cret", repr(parse_feed([entry("A", password="s3cret")])))


class DiffFeedTest(unittest.TestCase):

    def test_added_removed_changed(self):
        current = parse_feed([entry("A"), entry("B"), entry("C")])
        wanted = parse_feed([entry("A"), entry("C", password="rotated"), entry("D")])
        diff = diff_feed(current, wanted)
        self.assertEqual(["D"], [d.device_id for d in diff.added])
        self.assertEqual(["B"], diff.removed)
        self.assertEqual(["C"], [d.device_id for d in diff.changed])
        self.assertFalse(diff.empty)

    def test_profile_change_is_a_change(self):
        diff = diff_feed(parse_feed([entry("A")]), parse_feed([entry("A", profile="compact-emulator")]))
        self.assertEqual(["A"], [d.device_id for d in diff.changed])

    def test_same_feed_is_empty(self):
        self.assertTrue(diff_feed(parse_feed([entry("A")]), parse_feed([entry("A")])).empty)


class _Response:
    def __init__(self, status, body=None, text=None):
        self.status_code = status
        self._body = body
        self._text = text

    def json(self):
        if self._text is not None:
            raise ValueError("not json")
        return self._body


class FakeHttp:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, headers=None, timeout=None):
        self.calls.append((url, headers))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class FakePublisher:
    def __init__(self):
        self.credentials = {}
        self.forgotten = []

    def set_credentials(self, device_id, username, password, profile=None):
        self.credentials[device_id] = (username, password, profile)

    def forget_credentials(self, device_ids):
        for device_id in device_ids:
            self.forgotten.append(device_id)
            self.credentials.pop(device_id, None)


class SimulationFeedSourceTest(unittest.TestCase):

    def make(self, *responses):
        self.http = FakeHttp(*responses)
        self.publisher = FakePublisher()
        self.loaded = []
        source = SimulationFeedSource(URL, "tok", self.publisher, poll_seconds=30, http=self.http)
        source._on_devices = self.loaded.append
        return source

    def test_sends_the_token_header(self):
        source = self.make(_Response(200, []))
        source.refresh()
        url, headers = self.http.calls[0]
        self.assertEqual(URL, url)
        self.assertEqual("tok", headers[TOKEN_HEADER])

    def test_adds_then_removes_devices(self):
        source = self.make(_Response(200, [entry("A"), entry("B", profile="compact-emulator")]),
                           _Response(200, [entry("B", profile="compact-emulator")]))
        source.refresh()
        self.assertEqual(["A", "B"], self.loaded[-1])
        self.assertEqual(("user-B", "pw", "compact-emulator"), self.publisher.credentials["B"])

        diff = source.refresh()
        self.assertEqual(["A"], diff.removed)
        self.assertEqual(["B"], self.loaded[-1])
        self.assertEqual(["A"], self.publisher.forgotten)
        self.assertEqual(["B"], list(self.publisher.credentials))

    def test_unchanged_feed_does_not_reload(self):
        source = self.make(_Response(200, [entry("A")]), _Response(200, [entry("A")]))
        source.refresh()
        source.refresh()
        self.assertEqual(1, len(self.loaded))

    def test_rotated_password_updates_the_login(self):
        source = self.make(_Response(200, [entry("A")]), _Response(200, [entry("A", password="new")]))
        source.refresh()
        diff = source.refresh()
        self.assertEqual(["A"], [d.device_id for d in diff.changed])
        self.assertEqual(("user-A", "new", "default"), self.publisher.credentials["A"])

    def test_errors_keep_the_current_devices(self):
        cases = [
            (_Response(401), "401"),
            (_Response(503), "503"),
            (_Response(500), "HTTP 500"),
            (_Response(200, text="<html>"), "JSON"),
            (_Response(200, {"oops": 1}), "array"),
            (requests.ConnectionError("down"), "cannot reach"),
        ]
        for response, message in cases:
            with self.subTest(message):
                source = self.make(_Response(200, [entry("A")]), response)
                source.refresh()
                with self.assertRaises(FeedError) as error:
                    source.refresh()
                self.assertIn(message, str(error.exception))
                self.assertEqual([["A"]], self.loaded)
                self.assertEqual([], self.publisher.forgotten)
                self.assertIn(message, source.stats()["lastError"])
                self.assertEqual(1, source.stats()["deviceCount"])

    def test_stats_do_not_leak_passwords(self):
        source = self.make(_Response(200, [entry("A", password="s3cret")]))
        source.refresh()
        self.assertNotIn("s3cret", json.dumps(source.stats()))
        self.assertNotIn("tok", json.dumps(source.stats()))

    def test_requires_url_and_token(self):
        with self.assertRaises(ValueError):
            SimulationFeedSource(URL, "", FakePublisher())


class _Info:
    rc = mqtt.MQTT_ERR_SUCCESS
    mid = 1


class _FakeClient:
    def __init__(self):
        self.sent = []
        self.disconnected = False

    def publish(self, topic, payload, qos=0):
        self.sent.append((topic, qos))
        return _Info()

    def disconnect(self):
        self.disconnected = True

    def loop_stop(self):
        pass


class PublisherFeedCredentialsTest(unittest.TestCase):

    def test_feed_username_is_used_for_the_login(self):
        publisher = MqttPublisher("h", 8883, credentials={})
        publisher.set_credentials("A", "user-A", "pw", "compact-emulator")
        with mock.patch("interfaces.mqtt_publisher.mqtt.Client") as client_cls:
            publisher.connect()
            publisher.set_devices(["A"])
        client_cls.return_value.username_pw_set.assert_called_once_with("user-A", "pw")
        self.assertEqual("compact-emulator", publisher.profile_of("A"))

    def test_changed_login_closes_the_connection_and_forget_drops_it(self):
        publisher = MqttPublisher("h", 8883, credentials={})
        publisher.set_credentials("A", "user-A", "pw")
        client = _FakeClient()
        publisher._clients["A"] = client
        publisher._connected["A"] = True
        publisher.set_credentials("A", "user-A", "pw")
        self.assertFalse(client.disconnected)
        publisher.set_credentials("A", "user-A", "new")
        self.assertTrue(client.disconnected)
        publisher.forget_credentials(["A"])
        self.assertEqual("default", publisher.profile_of("A"))
        self.assertNotIn("A", publisher._credentials)

    def test_signals_and_heartbeats_use_qos_1(self):
        self.assertEqual(1, QOS)
        publisher = MqttPublisher("h", 8883, credentials={"A": "pw"})
        client = _FakeClient()
        publisher._clients["A"] = client
        publisher._connected["A"] = True
        publisher.publish_signal(Signal("A", "ACTIVATED", 600000, "2026-12-01T00:00:00+00:00"))
        publisher.publish_heartbeat("A")
        self.assertEqual([("sensors/A/signal", 1), ("sensors/A/heartbeat", 1)], client.sent)


PEM = b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"


class CliFeedModeTest(unittest.TestCase):

    def _serve(self, *extra):
        err = io.StringIO()
        with mock.patch("interfaces.mqtt_publisher.MqttPublisher") as publisher, \
                contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as exit_:
            cli.main(["serve", *extra])
        publisher.assert_not_called()
        return exit_.exception.code, err.getvalue()

    def test_feed_needs_a_token(self):
        with mock.patch.object(cli, "SIMULATOR_API_TOKEN", None):
            code, err = self._serve("--feed-url", URL, "--simulator-token", "")
        self.assertEqual(2, code)
        self.assertIn("SIMULATOR_API_TOKEN", err)

    def test_feed_and_credentials_file_are_exclusive(self):
        code, err = self._serve("--feed-url", URL, "--simulator-token", "t", "--credentials-file", "x.json")
        self.assertEqual(2, code)
        self.assertIn("only one device source", err)

    def test_ca_from_base64(self):
        path = cli.resolve_ca_cert(None, base64.b64encode(PEM).decode())
        try:
            with open(path, "rb") as f:
                self.assertEqual(PEM, f.read())
        finally:
            os.remove(path)

    def test_explicit_ca_path_wins(self):
        self.assertEqual("ca.crt", cli.resolve_ca_cert("ca.crt", base64.b64encode(PEM).decode()))

    def test_invalid_base64_ca(self):
        for value in ("%%%", base64.b64encode(b"not a cert").decode()):
            with self.subTest(value), self.assertRaises(ValueError):
                cli.resolve_ca_cert(None, value)

    def test_api_binds_to_localhost_by_default(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SIMULATOR_HOST", None)
            args = cli.build_parser().parse_args(["serve"])
        self.assertEqual("127.0.0.1", args.host)


class _RatePublisher(FakePublisher):
    """Enough of RateControlledTelemetryPublisher for the API routes."""

    def __init__(self):
        super().__init__()
        self.devices = None

    def set_devices(self, device_ids):
        self.devices = list(device_ids)


class ApiDeviceSourceTest(unittest.TestCase):

    def _api(self, **kwargs):
        from interfaces.api import SimulatorApi
        return SimulatorApi(sampler=mock.Mock(), publisher=self.publisher, **kwargs)

    def setUp(self):
        self.publisher = _RatePublisher()

    def test_update_without_a_device_source_is_rejected(self):
        api = self._api()
        response = api._app.test_client().post("/update")
        self.assertEqual(409, response.status_code)
        self.assertIn("SIMULATION_FEED_URL", response.get_json()["message"])
        self.assertEqual("manual", api.device_source)

    def test_update_polls_the_feed_and_devices_is_locked(self):
        feed = SimulationFeedSource(URL, "tok", self.publisher, http=FakeHttp(_Response(200, [entry("A")])))
        api = self._api(device_feed=feed)
        feed._on_devices = api._load_devices
        client = api._app.test_client()
        response = client.post("/update")
        self.assertEqual(200, response.status_code)
        self.assertEqual(["A"], response.get_json()["deviceIds"])
        self.assertEqual(["A"], self.publisher.devices)
        self.assertEqual(409, client.put("/devices", json={"deviceIds": ["X"]}).status_code)
        self.assertEqual("feed", api.device_source)

    def test_update_reports_feed_errors(self):
        feed = SimulationFeedSource(URL, "tok", self.publisher, http=FakeHttp(_Response(401)))
        response = self._api(device_feed=feed)._app.test_client().post("/update")
        self.assertEqual(502, response.status_code)
        self.assertIn("401", response.get_json()["message"])

if __name__ == "__main__":
    unittest.main()

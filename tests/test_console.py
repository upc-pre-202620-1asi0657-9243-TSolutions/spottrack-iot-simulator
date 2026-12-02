import json
import os
import subprocess
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))

from console import server  # noqa: E402
from console.server import (Console, ConsoleConfig, create_app, parse_backend_health,  # noqa: E402
                            parse_instances, parse_remote_stats, parse_sys_lines)
from interfaces.signal_sender import SendResult  # noqa: E402
from model.simulation_feed import FeedDevice, FeedError  # noqa: E402

TOKEN = "sim-token-SECRET-1234"
ADMIN_PW = "admin-pw-SECRET-5678"
DEVICE_PW_1 = "device-pw-SECRET-aaaa"
DEVICE_PW_2 = "device-pw-SECRET-bbbb"
SECRETS = (TOKEN, ADMIN_PW, DEVICE_PW_1, DEVICE_PW_2)

INSTANCES_JSON = json.dumps([
    {"name": f"spottrack-dev-broker-{i}", "status": status,
     "networkInterfaces": [{"networkIP": f"10.128.0.{10 + i}"}]}
    for i, status in ((1, "RUNNING"), (2, "RUNNING"), (3, "TERMINATED"))
])
HEALTH_JSON = json.dumps([{
    "backend": "https://www.googleapis.com/compute/v1/projects/p/zones/z/instanceGroups/spottrack-dev-brokers",
    "status": {"kind": "compute#backendServiceGroupHealth", "healthStatus": [
        {"healthState": "HEALTHY", "instance": "https://x/zones/z/instances/spottrack-dev-broker-1",
         "ipAddress": "10.128.0.11", "port": 8883},
        {"healthState": "UNHEALTHY", "instance": "https://x/zones/z/instances/spottrack-dev-broker-2",
         "ipAddress": "10.128.0.12", "port": 8883},
    ]},
}])
HEALTH_STOPPED_JSON = json.dumps([{"backend": "https://x/instanceGroups/g",
                                   "status": {"kind": "compute#backendServiceGroupHealth"}}])
BACKEND_HEALTH = {
    "status": "DEGRADED", "heartbeatTimeoutSeconds": 30, "internalField": "drop me",
    "brokers": [{"brokerUrl": "ssl://10.128.0.11:8883", "connected": True, "lastConnectedAt": "t1",
                 "lastDisconnectedAt": None, "lastError": None, "extra": 1},
                {"brokerUrl": "ssl://10.128.0.12:8883", "connected": False, "lastConnectedAt": None,
                 "lastDisconnectedAt": "t2", "lastError": "Connection refused"}],
    "rejectedSignals": {"total": 3, "byProfile": {"default": 3}, "lastRejected": {"reason": "bad json"}},
}
SYS_OUTPUT = """@@LOG_WINDOW 10
@@LOG_CONNECTED 7
@@SYS_BEGIN
$SYS/broker/messages/received 1520
$SYS/broker/messages/sent 1490
$SYS/broker/publish/messages/received 812
$SYS/broker/clients/connected 4
$SYS/broker/uptime 3725 seconds
@@SYS_END 0
"""
DENIED_OUTPUT = """@@LOG_WINDOW 10
@@LOG_CONNECTED 5
@@SYS_BEGIN
All subscription requests were denied.
@@SYS_END 1
"""


def proc(stdout="", returncode=0, stderr=""):
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


class FakeRunner:
    """Answers the gcloud calls of the console; records them (args + stdin)."""

    def __init__(self, instances=INSTANCES_JSON, health=HEALTH_JSON, ssh=None):
        self.calls = []
        self.instances, self.health = instances, health
        self.ssh = ssh or {}

    def __call__(self, args, timeout, stdin=None):
        self.calls.append((args, timeout, stdin))
        if args[1:4] == ["compute", "instances", "list"]:
            return self.instances if isinstance(self.instances, subprocess.CompletedProcess) else proc(self.instances)
        if args[1:4] == ["compute", "backend-services", "get-health"]:
            return self.health if isinstance(self.health, subprocess.CompletedProcess) else proc(self.health)
        if args[1:3] == ["compute", "ssh"]:
            answer = self.ssh.get(args[3], proc("", 255, "ssh: connect failed"))
            if isinstance(answer, Exception):
                raise answer
            return answer
        raise AssertionError(f"unexpected command {args}")


class FakeResponse:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def json(self):
        return self._body


class FakeHttp:
    def __init__(self, health_status=200):
        self.posts, self.gets = [], []
        self.health_status = health_status

    def post(self, url, json=None, timeout=None):
        self.posts.append((url, json))
        return FakeResponse(200, {"id": 1, "username": json["username"], "token": "jwt-TOKEN-xyz"})

    def get(self, url, headers=None, timeout=None):
        self.gets.append((url, headers))
        return FakeResponse(self.health_status, BACKEND_HEALTH)


class FakeFeed:
    def __init__(self, devices=None, error=None):
        self.devices, self.error = devices, error

    def fetch(self):
        if self.error:
            raise self.error
        return self.devices


DEVICES = {
    "dev-1": FeedDevice("dev-1", "dev-1", DEVICE_PW_1, "default"),
    "dev-2": FeedDevice("dev-2", "dev-2", DEVICE_PW_2, "compact-emulator"),
}


def config(**overrides):
    base = dict(feed_url="https://api/feed", simulator_token=TOKEN, admin_email="admin@x.io",
                admin_password=ADMIN_PW, ca_cert="/tmp/ca.crt")
    base.update(overrides)
    return ConsoleConfig(**base)


class ConsoleTestCase(unittest.TestCase):

    def make(self, cfg=None, runner=None, http=None, publish=None, feed=None):
        self.runner = runner or FakeRunner()
        self.http = http or FakeHttp()
        self.published = []

        def default_publish(host, port, username, password, ca, client_id, topic, payload, timeout=10.0):
            self.published.append(dict(host=host, port=port, username=username, password=password,
                                       ca=ca, client_id=client_id, topic=topic, payload=payload))
            return SendResult(topic, payload, True, "Success", True, "Success")

        self.console = Console(cfg or config(), runner=self.runner, http=self.http,
                               publish=publish or default_publish,
                               feed_factory=lambda: feed or FakeFeed(DEVICES))
        self.client = create_app(self.console).test_client()
        return self.client

    def assertNoSecrets(self, response):
        text = response.get_data(as_text=True)
        for secret in SECRETS + ("jwt-TOKEN-xyz",):
            self.assertNotIn(secret, text)


class ParsingTest(unittest.TestCase):

    def test_get_health_maps_instances_to_states(self):
        health = parse_backend_health(HEALTH_JSON)
        self.assertEqual(health["spottrack-dev-broker-1"], {"state": "HEALTHY", "ip": "10.128.0.11"})
        self.assertEqual(health["spottrack-dev-broker-2"]["state"], "UNHEALTHY")
        self.assertNotIn("spottrack-dev-broker-3", health)

    def test_get_health_without_health_status_is_empty(self):
        self.assertEqual(parse_backend_health(HEALTH_STOPPED_JSON), {})
        self.assertEqual(parse_backend_health(""), {})

    def test_get_health_odd_state_is_unknown(self):
        raw = json.dumps([{"status": {"healthStatus": [{"instance": "a/b/vm-1", "healthState": "DRAINING"}]}}])
        self.assertEqual(parse_backend_health(raw)["vm-1"]["state"], "UNKNOWN")

    def test_instances(self):
        inst = parse_instances(INSTANCES_JSON)
        self.assertEqual(inst["spottrack-dev-broker-3"], {"status": "TERMINATED", "ip": "10.128.0.13"})

    def test_sys_lines(self):
        counters = parse_sys_lines("$SYS/broker/uptime 3725 seconds\n$SYS/broker/messages/received 10\n"
                                   "noise line\n$SYS/broker/clients/connected abc\n")
        self.assertEqual(counters, {"uptimeSeconds": 3725, "messagesReceived": 10})

    def test_remote_stats_with_sys(self):
        stats = parse_remote_stats(SYS_OUTPUT)
        self.assertEqual(stats["source"], "sys")
        self.assertEqual(stats["counters"], {"messagesReceived": 1520, "messagesSent": 1490,
                                             "publishReceived": 812, "clientsConnected": 4,
                                             "uptimeSeconds": 3725})
        self.assertIsNone(stats["sysError"])
        self.assertEqual(stats["logConnections"], {"label": "connections (log)", "count": 7, "windowMinutes": 10})

    def test_remote_stats_sys_denied_falls_back_to_log(self):
        stats = parse_remote_stats(DENIED_OUTPUT)
        self.assertEqual(stats["source"], "log")
        self.assertEqual(stats["counters"], {})
        self.assertIn("no permitido", stats["sysError"])
        self.assertEqual(stats["logConnections"]["count"], 5)

    def test_remote_stats_error_marker(self):
        stats = parse_remote_stats("@@LOG_WINDOW 10\n@@LOG_CONNECTED 0\n@@ERR cannot read the password\n")
        self.assertEqual(stats["error"], "cannot read the password")
        self.assertEqual(stats["source"], "log")

    def test_remote_script_never_puts_the_password_on_a_command_line(self):
        script = server.REMOTE_STATS_SCRIPT
        self.assertNotIn('-P "$MQ_PW"', script.replace("printf", ""))  # only inside the options file
        self.assertIn("-e MQ_PW ", script)
        self.assertIn("XDG_CONFIG_HOME", script)
        self.assertIn('\\$SYS/broker/uptime', script)


class BrokersEndpointTest(ConsoleTestCase):

    def test_brokers_combine_vm_lb_and_backend(self):
        res = self.make().get("/api/brokers")
        self.assertEqual(res.status_code, 200)
        body = res.get_json()
        by_name = {b["name"]: b for b in body["brokers"]}
        self.assertEqual(by_name["spottrack-dev-broker-1"]["vmStatus"], "RUNNING")
        self.assertEqual(by_name["spottrack-dev-broker-1"]["lbHealth"], "HEALTHY")
        self.assertTrue(by_name["spottrack-dev-broker-1"]["backendConnected"])
        self.assertEqual(by_name["spottrack-dev-broker-2"]["lbHealth"], "UNHEALTHY")
        self.assertFalse(by_name["spottrack-dev-broker-2"]["backendConnected"])
        self.assertEqual(by_name["spottrack-dev-broker-2"]["lastError"], "Connection refused")
        self.assertEqual(by_name["spottrack-dev-broker-3"]["lbHealth"], "UNKNOWN")
        self.assertIsNone(by_name["spottrack-dev-broker-3"]["backendConnected"])
        self.assertEqual(body["loadBalancer"]["healthy"], 1)
        self.assertEqual(body["loadBalancer"]["total"], 3)
        self.assertEqual(body["errors"], {})
        self.assertNoSecrets(res)

    def test_gcloud_commands_use_project_region_and_backend_service(self):
        self.make().get("/api/brokers")
        cmds = [c[0] for c in self.runner.calls]
        health = next(c for c in cmds if "get-health" in c)
        self.assertIn("spottrack-dev-mqtt-backend", health)
        self.assertIn("--region=us-central1", health)
        self.assertEqual(health[-2:], ["--project", "spottrack-507400"])

    def test_brokers_are_cached_for_ten_seconds(self):
        client = self.make()
        client.get("/api/brokers")
        second = client.get("/api/brokers").get_json()
        self.assertTrue(second["cached"])
        self.assertEqual(len([c for c in self.runner.calls if "list" in c[0]]), 1)
        client.get("/api/brokers?fresh=1")
        self.assertEqual(len([c for c in self.runner.calls if "list" in c[0]]), 2)

    def test_gcloud_failure_is_reported_not_raised(self):
        runner = FakeRunner(instances=proc("", 1, "WARNING: x\nERROR: (gcloud) not authenticated"),
                            health=proc("", 1, "ERROR: boom"))
        res = self.make(runner=runner).get("/api/brokers")
        self.assertEqual(res.status_code, 200)
        body = res.get_json()
        self.assertEqual(body["errors"]["instances"], "ERROR: (gcloud) not authenticated")
        self.assertEqual([b["name"] for b in body["brokers"]],
                         ["spottrack-dev-broker-1", "spottrack-dev-broker-2", "spottrack-dev-broker-3"])
        self.assertTrue(all(b["vmStatus"] == "UNKNOWN" for b in body["brokers"]))

    def test_gcloud_missing_or_slow(self):
        def runner(args, timeout, stdin=None):
            if "list" in args:
                raise FileNotFoundError("gcloud")
            raise subprocess.TimeoutExpired(args, timeout)
        body = self.make(runner=runner).get("/api/brokers").get_json()
        self.assertIn("PATH", body["errors"]["instances"])
        self.assertIn("no respondió", body["errors"]["lbHealth"])

    def test_without_admin_credentials_backend_is_not_called(self):
        res = self.make(cfg=config(admin_email=None, admin_password=None)).get("/api/brokers")
        body = res.get_json()
        self.assertFalse(body["backend"]["configured"])
        self.assertEqual(self.http.posts, [])
        self.assertTrue(all(b["backendConnected"] is None for b in body["brokers"]))

    def test_default_runner_uses_subprocess(self):
        with mock.patch.object(server.subprocess, "run", return_value=proc(INSTANCES_JSON)) as run:
            console = Console(config(), http=FakeHttp())
            instances, err = console._instances()
        self.assertIsNone(err)
        self.assertIn("spottrack-dev-broker-1", instances)
        self.assertEqual(run.call_args.args[0][0], "gcloud")


class StatsEndpointTest(ConsoleTestCase):

    def test_stats_per_broker_with_errors_isolated(self):
        runner = FakeRunner(ssh={"spottrack-dev-broker-1": proc(SYS_OUTPUT),
                                 "spottrack-dev-broker-2": proc(DENIED_OUTPUT)})
        res = self.make(runner=runner).get("/api/brokers/stats")
        self.assertEqual(res.status_code, 200)
        by_name = {b["name"]: b for b in res.get_json()["brokers"]}
        self.assertEqual(by_name["spottrack-dev-broker-1"]["source"], "sys")
        self.assertEqual(by_name["spottrack-dev-broker-1"]["counters"]["publishReceived"], 812)
        self.assertEqual(by_name["spottrack-dev-broker-2"]["source"], "log")
        self.assertEqual(by_name["spottrack-dev-broker-2"]["logConnections"]["label"], "connections (log)")
        self.assertIn("TERMINATED", by_name["spottrack-dev-broker-3"]["error"])
        ssh_targets = [c[0][3] for c in runner.calls if c[0][1:3] == ["compute", "ssh"]]
        self.assertEqual(sorted(ssh_targets), ["spottrack-dev-broker-1", "spottrack-dev-broker-2"])
        self.assertNoSecrets(res)

    def test_ssh_uses_iap_and_sends_the_script_on_stdin(self):
        runner = FakeRunner(ssh={"spottrack-dev-broker-1": proc(SYS_OUTPUT)})
        self.make(runner=runner).get("/api/brokers/stats?minutes=15")
        args, timeout, stdin = next(c for c in runner.calls if c[0][3:4] == ["spottrack-dev-broker-1"])
        self.assertIn("--tunnel-through-iap", args)
        self.assertIn("--zone=us-central1-a", args)
        self.assertIn("--command=sudo bash -s", args)
        self.assertEqual(timeout, server.SSH_TIMEOUT)
        self.assertIn("MINUTES=15", stdin)
        self.assertIn("/mosquitto/config/certs/ca.crt", stdin)
        for secret in SECRETS:
            self.assertNotIn(secret, " ".join(args) + stdin)

    def test_ssh_failure_and_timeout_are_per_broker(self):
        runner = FakeRunner(ssh={"spottrack-dev-broker-1": subprocess.TimeoutExpired("gcloud", 25)})
        body = self.make(runner=runner).get("/api/brokers/stats").get_json()
        by_name = {b["name"]: b for b in body["brokers"]}
        self.assertIn("no respondió", by_name["spottrack-dev-broker-1"]["error"])
        self.assertEqual(by_name["spottrack-dev-broker-2"]["error"], "ssh: connect failed")

    def test_bad_minutes(self):
        self.assertEqual(self.make().get("/api/brokers/stats?minutes=x").status_code, 400)


class DevicesEndpointTest(ConsoleTestCase):

    def test_devices_strip_passwords(self):
        res = self.make().get("/api/devices")
        self.assertEqual(res.status_code, 200)
        body = res.get_json()
        self.assertEqual(body["devices"], [{"deviceId": "dev-1", "profile": "default"},
                                           {"deviceId": "dev-2", "profile": "compact-emulator"}])
        self.assertIn("compact-emulator", body["profiles"])
        self.assertNotIn("password", res.get_data(as_text=True))
        self.assertNotIn("username", res.get_data(as_text=True))
        self.assertNoSecrets(res)

    def test_devices_without_feed_config_is_503(self):
        res = self.make(cfg=config(feed_url=None, simulator_token=None)).get("/api/devices")
        self.assertEqual(res.status_code, 503)
        self.assertFalse(res.get_json()["configured"])
        self.assertIn("SIMULATION_FEED_URL", res.get_json()["error"])

    def test_feed_error_is_502(self):
        res = self.make(feed=FakeFeed(error=FeedError("simulation feed rejected the token (401)"))).get("/api/devices")
        self.assertEqual(res.status_code, 502)
        self.assertIn("401", res.get_json()["error"])


class SendEndpointTest(ConsoleTestCase):

    def post(self, body, **make):
        client = self.make(**make)
        return client.post("/api/send", json=body)

    def test_send_motion_through_the_lb_with_feed_credentials(self):
        res = self.post({"kind": "motion", "device": "dev-2", "count": 2, "durationMin": 5})
        self.assertEqual(res.status_code, 200)
        body = res.get_json()
        self.assertEqual(body["deviceId"], "dev-2")
        self.assertEqual(body["profile"], "compact-emulator")
        self.assertEqual([a["status"] for a in body["attempts"]], ["SENT", "SENT"])
        self.assertEqual(body["attempts"][0]["topic"], "sensors/dev-2/signal")
        self.assertEqual(json.loads(body["attempts"][0]["payload"])["dur"], 300)
        self.assertEqual(len(self.published), 2)
        self.assertEqual(self.published[0]["password"], DEVICE_PW_2)
        self.assertEqual((self.published[0]["host"], self.published[0]["port"]), ("136.112.191.38", 8883))
        self.assertNotEqual(self.published[0]["client_id"], self.published[1]["client_id"])
        self.assertNoSecrets(res)

    def test_statuses_refused_and_rejected(self):
        answers = iter([SendResult("t", "p", False, "Bad user name or password", False),
                        SendResult("t", "p", True, "Success", False, "Not authorized")])
        res = self.post({"kind": "heartbeat", "count": 2, "wrongPassword": True},
                        publish=lambda *a, **k: next(answers))
        attempts = res.get_json()["attempts"]
        self.assertEqual([a["status"] for a in attempts], ["REFUSED", "REJECTED"])
        self.assertEqual(attempts[0]["connectReason"], "Bad user name or password")
        self.assertEqual(attempts[1]["publishReason"], "Not authorized")

    def test_wrong_password_topic_device_and_raw_payload(self):
        res = self.post({"kind": "motion", "device": "dev-1", "wrongPassword": True,
                         "topicDevice": "dev-2", "rawPayload": "{not json"})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(self.published[0]["password"], "wrong-password")
        self.assertEqual(self.published[0]["topic"], "sensors/dev-2/signal")
        self.assertEqual(self.published[0]["payload"], "{not json")

    def test_unreachable_broker_is_refused(self):
        def boom(*a, **k):
            raise ConnectionRefusedError("[Errno 61] Connection refused")
        attempt = self.post({"kind": "motion"}, publish=boom).get_json()["attempts"][0]
        self.assertEqual(attempt["status"], "REFUSED")
        self.assertIn("Connection refused", attempt["connectReason"])

    def test_count_bounds(self):
        for count in (0, 21, -1, "3", 2.5, True):
            res = self.post({"kind": "motion", "count": count})
            self.assertEqual(res.status_code, 400, count)
            self.assertIn("count", res.get_json()["error"])
        self.assertEqual(self.published, [])

    def test_count_20_is_allowed(self):
        res = self.post({"kind": "heartbeat", "count": 20})
        self.assertEqual(len(res.get_json()["attempts"]), 20)

    def test_kind_validation(self):
        res = self.post({"kind": "explode"})
        self.assertEqual(res.status_code, 400)
        self.assertIn("kind", res.get_json()["error"])

    def test_other_validation(self):
        for body in ({"kind": "motion", "durationMin": 0}, {"kind": "motion", "profile": "xml"},
                     {"kind": "motion", "device": "a b"}, {"kind": "motion", "rawPayload": "x" * 5000},
                     ["not", "an", "object"]):
            self.assertEqual(self.post(body).status_code, 400, body)

    def test_non_json_body(self):
        res = self.make().post("/api/send", data="nope", content_type="text/plain")
        self.assertEqual(res.status_code, 400)

    def test_unknown_device_is_400(self):
        res = self.post({"kind": "motion", "device": "dev-9"})
        self.assertEqual(res.status_code, 400)
        self.assertIn("dev-9", res.get_json()["error"])

    def test_without_feed_is_503(self):
        res = self.post({"kind": "motion"}, cfg=config(feed_url=None))
        self.assertEqual(res.status_code, 503)

    def test_secret_in_an_error_reason_is_scrubbed(self):
        def leaky(*a, **k):
            return SendResult("t", "p", False, f"weird broker echo {DEVICE_PW_1}", False)
        res = self.post({"kind": "motion", "device": "dev-1"}, publish=leaky)
        self.assertIn("***", res.get_json()["attempts"][0]["connectReason"])
        self.assertNoSecrets(res)


class BackendHealthEndpointTest(ConsoleTestCase):

    def test_trimmed_health(self):
        res = self.make().get("/api/backend-health")
        self.assertEqual(res.status_code, 200)
        body = res.get_json()
        self.assertEqual(body["status"], "DEGRADED")
        self.assertNotIn("internalField", body)
        self.assertNotIn("extra", body["brokers"][0])
        self.assertEqual(body["rejectedSignals"]["total"], 3)
        self.assertEqual(self.http.posts[0][1], {"username": "admin@x.io", "password": ADMIN_PW})
        self.assertEqual(self.http.gets[0][1]["Authorization"], "Bearer jwt-TOKEN-xyz")
        self.assertNoSecrets(res)

    def test_token_is_reused_and_renewed_on_401(self):
        client = self.make()
        client.get("/api/backend-health")
        client.get("/api/backend-health")
        self.assertEqual(len(self.http.posts), 1)
        self.http.health_status = 401
        res = client.get("/api/backend-health")
        self.assertEqual(res.status_code, 502)
        self.assertEqual(len(self.http.posts), 2)

    def test_without_admin_credentials_is_503(self):
        res = self.make(cfg=config(admin_password=None)).get("/api/backend-health")
        self.assertEqual(res.status_code, 503)
        self.assertIn("SPOTTRACK_ADMIN_EMAIL", res.get_json()["error"])

    def test_unreachable_backend_is_502_without_details(self):
        import requests

        class DownHttp(FakeHttp):
            def post(self, url, json=None, timeout=None):
                raise requests.ConnectionError(f"failed with {json['password']}")
        res = self.make(http=DownHttp()).get("/api/backend-health")
        self.assertEqual(res.status_code, 502)
        self.assertNoSecrets(res)


class PageAndConfigTest(ConsoleTestCase):

    def test_index_is_served(self):
        res = self.make().get("/")
        self.assertEqual(res.status_code, 200)
        self.assertIn("Consola de brokers", res.get_data(as_text=True))

    def test_config_has_no_secrets(self):
        res = self.make().get("/api/config")
        body = res.get_json()
        self.assertTrue(body["feedConfigured"])
        self.assertTrue(body["mqtt"]["tls"])
        self.assertNoSecrets(res)
        self.assertNotIn("feed_url", json.dumps(body))

    def test_config_from_env(self):
        cfg = ConsoleConfig.from_env({"SIMULATOR_API_TOKEN": TOKEN, "MQTT_PORT": "1883",
                                      "GCP_ZONE": "europe-west1-b", "SPOTTRACK_API": "https://x/"})
        self.assertEqual(cfg.mqtt_port, 1883)
        self.assertEqual(cfg.gcp_region, "europe-west1")
        self.assertEqual(cfg.api_url, "https://x")
        self.assertEqual(cfg.mqtt_host, "136.112.191.38")
        self.assertFalse(cfg.feed_configured)

    def test_refuses_to_bind_outside_localhost(self):
        with self.assertRaises(SystemExit):
            server.run(host="0.0.0.0")


if __name__ == "__main__":
    unittest.main()

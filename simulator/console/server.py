"""Broker console: a local page + JSON API to watch and probe the MQTT brokers during a demo.

Runs on the laptop and binds to 127.0.0.1 only. It never returns nor logs a secret:
the device passwords come from the simulation feed and stay in memory, the dynsec admin
password is read ON the broker VM (see REMOTE_STATS_SCRIPT) and never reaches the laptop.

    python simulator/cli.py console            # or: python simulator/console/server.py

Endpoints (JSON): /api/config, /api/brokers, /api/brokers/stats, /api/devices,
/api/send (POST), /api/backend-health. The page is served at /.
"""

import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

SIMULATOR_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if SIMULATOR_DIR not in sys.path:
    sys.path.insert(0, SIMULATOR_DIR)

import requests  # noqa: E402
from flask import Flask, jsonify, request, send_from_directory  # noqa: E402

from interfaces.signal_sender import KINDS, build_message, pick_device, publish_once  # noqa: E402
from model.payload_profiles import DEFAULT_PROFILE, SUPPORTED_PROFILES  # noqa: E402
from model.simulation_feed import FeedError  # noqa: E402

logger = logging.getLogger("console")

STATIC_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_PORT = 5050
DEFAULT_API = "https://136-112-111-65.sslip.io"
DEFAULT_MQTT_HOST = "136.112.191.38"
CACHE_SECONDS = 10
GCLOUD_TIMEOUT = 20
SSH_TIMEOUT = 25
MAX_COUNT = 20
MAX_RAW_PAYLOAD = 4096
CA_IN_CONTAINER = "/mosquitto/config/certs/ca.crt"

SYS_TOPICS = {
    "$SYS/broker/messages/received": "messagesReceived",
    "$SYS/broker/messages/sent": "messagesSent",
    "$SYS/broker/publish/messages/received": "publishReceived",
    "$SYS/broker/clients/connected": "clientsConnected",
    "$SYS/broker/uptime": "uptimeSeconds",
}

# Runs as root on the broker VM (`gcloud compute ssh ... --command "sudo bash -s"`, script on
# stdin, so nothing of it shows up in `ps` on the laptop). The VM is Container-Optimized OS
# (no gcloud): like broker-startup.sh it reads the secret <prefix>-mqtt-broker-users with the
# VM's service-account token and keeps only the dynsec admin's line. The password is handed to
# docker as an inherited env var (-e MQ_PW, no value on the command line) and to mosquitto_sub
# through a private options file ($XDG_CONFIG_HOME/mosquitto_sub), never as -P <password>.
# The log count runs always: dynsec's admin role is reduced to $CONTROL, so $SYS is usually
# denied and "New client connected" lines are the fallback.
REMOTE_STATS_SCRIPT = r"""
set -u
md() { curl -sf -H "Metadata-Flavor: Google" "http://metadata.google.internal/computeMetadata/v1/$1"; }
MINUTES=__MINUTES__
echo "@@LOG_WINDOW $MINUTES"
echo "@@LOG_CONNECTED $(docker logs --since "${MINUTES}m" mosquitto 2>&1 | grep -c 'New client connected')"
PROJECT=$(md instance/attributes/project-id)
PREFIX=$(md instance/attributes/secret-prefix)
MQ_USER=$(md instance/attributes/mqtt-dynsec-admin-username)
TOKEN=$(md instance/service-accounts/default/token | grep -o '"access_token": *"[^"]*"' | cut -d'"' -f4)
MQ_PW=$(curl -sf -H "Authorization: Bearer $TOKEN" \
  "https://secretmanager.googleapis.com/v1/projects/$PROJECT/secrets/$PREFIX-mqtt-broker-users/versions/latest:access" \
  | grep -o '"data": *"[^"]*"' | cut -d'"' -f4 | base64 -d | grep -m1 "^$MQ_USER:" | cut -d: -f2-)
unset TOKEN
if [ -z "$MQ_PW" ]; then echo "@@ERR cannot read the dynsec admin password on the VM"; exit 0; fi
export MQ_USER MQ_PW
echo "@@SYS_BEGIN"
docker exec -e MQ_USER -e MQ_PW mosquitto sh -c '
  d=$(mktemp -d); chmod 700 "$d"
  printf "%s\n" "-u $MQ_USER" "-P $MQ_PW" > "$d/mosquitto_sub"
  XDG_CONFIG_HOME="$d" mosquitto_sub -h localhost -p 8883 --cafile __CA__ --insecure \
    -t "\$SYS/broker/messages/received" -t "\$SYS/broker/messages/sent" \
    -t "\$SYS/broker/publish/messages/received" -t "\$SYS/broker/clients/connected" \
    -t "\$SYS/broker/uptime" -C 5 -W 5 -v 2>&1
  rc=$?; rm -rf "$d"; exit $rc'
echo "@@SYS_END $?"
"""


# ---------------------------------------------------------------- config

@dataclass
class ConsoleConfig:
    feed_url: Optional[str] = None
    simulator_token: Optional[str] = None
    mqtt_host: str = DEFAULT_MQTT_HOST
    mqtt_port: int = 8883
    ca_cert: Optional[str] = None
    topic_prefix: str = "sensors"
    api_url: str = DEFAULT_API
    admin_email: Optional[str] = None
    admin_password: Optional[str] = None
    gcp_project: str = "spottrack-507400"
    gcp_zone: str = "us-central1-a"
    name_prefix: str = "spottrack-dev"
    broker_count: int = 3

    @property
    def gcp_region(self) -> str:
        return self.gcp_zone.rsplit("-", 1)[0]

    @property
    def backend_service(self) -> str:
        return f"{self.name_prefix}-mqtt-backend"

    @property
    def broker_names(self) -> List[str]:
        return [f"{self.name_prefix}-broker-{i}" for i in range(1, self.broker_count + 1)]

    @property
    def admin_configured(self) -> bool:
        return bool(self.admin_email and self.admin_password)

    @property
    def feed_configured(self) -> bool:
        return bool(self.feed_url and self.simulator_token)

    def secrets(self) -> List[str]:
        return [s for s in (self.simulator_token, self.admin_password) if s]

    @classmethod
    def from_env(cls, env=None) -> "ConsoleConfig":
        env = os.environ if env is None else env
        from cli import resolve_ca_cert  # same CA handling as `send` (path or base64)
        return cls(
            feed_url=env.get("SIMULATION_FEED_URL") or None,
            simulator_token=env.get("SIMULATOR_API_TOKEN") or None,
            mqtt_host=env.get("MQTT_HOST") or DEFAULT_MQTT_HOST,
            mqtt_port=int(env.get("MQTT_PORT") or 8883),
            ca_cert=resolve_ca_cert(env.get("MQTT_CA_CERT") or None, env.get("MQTT_CA_CERT_B64") or None),
            topic_prefix=env.get("MQTT_TOPIC_PREFIX") or "sensors",
            api_url=(env.get("SPOTTRACK_API") or DEFAULT_API).rstrip("/"),
            admin_email=env.get("SPOTTRACK_ADMIN_EMAIL") or None,
            admin_password=env.get("SPOTTRACK_ADMIN_PASSWORD") or None,
            gcp_project=env.get("GCP_PROJECT") or "spottrack-507400",
            gcp_zone=env.get("GCP_ZONE") or "us-central1-a",
            name_prefix=env.get("SPOTTRACK_NAME_PREFIX") or "spottrack-dev",
        )


# ---------------------------------------------------------------- parsing (pure)

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _last_segment(url: Optional[str]) -> str:
    return (url or "").rstrip("/").rsplit("/", 1)[-1]


def parse_instances(raw: str) -> Dict[str, dict]:
    """`gcloud compute instances list --format=json` -> {name: {status, ip}}."""
    result = {}
    for item in json.loads(raw or "[]"):
        nics = item.get("networkInterfaces") or [{}]
        result[item.get("name")] = {"status": item.get("status") or "UNKNOWN",
                                    "ip": nics[0].get("networkIP")}
    return result


def parse_backend_health(raw: str) -> Dict[str, dict]:
    """`gcloud compute backend-services get-health --format=json` -> {instance name: {state, ip}}.

    An instance the balancer does not report (e.g. a stopped VM) is simply absent: the caller
    shows it as UNKNOWN.
    """
    result = {}
    for group in json.loads(raw or "[]"):
        status = group.get("status") or {}
        for entry in status.get("healthStatus") or []:
            name = _last_segment(entry.get("instance"))
            state = entry.get("healthState") or "UNKNOWN"
            result[name] = {"state": state if state in ("HEALTHY", "UNHEALTHY") else "UNKNOWN",
                            "ip": entry.get("ipAddress")}
    return result


def _number(value: str):
    match = re.match(r"\s*(-?\d+(?:\.\d+)?)", value)
    if not match:
        return None
    text = match.group(1)
    return float(text) if "." in text else int(text)


def parse_sys_lines(text: str) -> Dict[str, object]:
    """mosquitto_sub -v lines ("<topic> <value>") -> {counterName: number}; other lines ignored."""
    counters = {}
    for line in (text or "").splitlines():
        topic, _, value = line.strip().partition(" ")
        if topic in SYS_TOPICS:
            number = _number(value)  # uptime comes as "1234 seconds"
            if number is not None:
                counters[SYS_TOPICS[topic]] = number
    return counters


def parse_remote_stats(output: str) -> dict:
    """Splits the marked output of REMOTE_STATS_SCRIPT into $SYS counters and the log count."""
    result = {"counters": {}, "sysError": None, "logConnections": None, "error": None}
    window, connected = None, None
    sys_lines, in_sys, sys_rc = [], False, None
    for line in (output or "").splitlines():
        if line.startswith("@@SYS_BEGIN"):
            in_sys = True
        elif line.startswith("@@SYS_END"):
            in_sys = False
            sys_rc = _number(line[len("@@SYS_END"):])
        elif in_sys:
            sys_lines.append(line)
        elif line.startswith("@@LOG_WINDOW"):
            window = _number(line[len("@@LOG_WINDOW"):])
        elif line.startswith("@@LOG_CONNECTED"):
            connected = _number(line[len("@@LOG_CONNECTED"):])
        elif line.startswith("@@ERR"):
            result["error"] = line[len("@@ERR"):].strip()
    result["counters"] = parse_sys_lines("\n".join(sys_lines))
    if connected is not None:
        result["logConnections"] = {"label": "connections (log)", "count": connected,
                                    "windowMinutes": window}
    if not result["counters"] and (sys_lines or sys_rc not in (None, 0)):
        other = [l.strip() for l in sys_lines if l.strip() and not l.startswith("$SYS/")]
        if any("denied" in l.lower() or "not authori" in l.lower() for l in other):
            result["sysError"] = "$SYS no permitido para el usuario admin de dynsec"
        else:
            result["sysError"] = (other[-1] if other else f"mosquitto_sub terminó con código {sys_rc}")[:300]
    result["source"] = "sys" if result["counters"] else ("log" if connected is not None else None)
    return result


def trim_backend_health(body: dict) -> dict:
    rejected = body.get("rejectedSignals") or {}
    return {
        "status": body.get("status"),
        "heartbeatTimeoutSeconds": body.get("heartbeatTimeoutSeconds"),
        "brokers": [{k: b.get(k) for k in ("brokerUrl", "connected", "lastConnectedAt",
                                            "lastDisconnectedAt", "lastError")}
                    for b in body.get("brokers") or []],
        "rejectedSignals": {"total": rejected.get("total"), "byProfile": rejected.get("byProfile"),
                            "lastRejected": rejected.get("lastRejected")},
    }


def status_of(connected: bool, published: bool) -> str:
    if not connected:
        return "REFUSED"
    return "SENT" if published else "REJECTED"


class ValidationError(ValueError):
    pass


def validate_send(body) -> dict:
    """Checks the /api/send body; returns normalized options or raises ValidationError."""
    if not isinstance(body, dict):
        raise ValidationError("el cuerpo debe ser un objeto JSON")
    kind = body.get("kind", "motion")
    if kind not in KINDS:
        raise ValidationError(f"kind debe ser uno de: {', '.join(KINDS)}")
    count = body.get("count", 1)
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= MAX_COUNT:
        raise ValidationError(f"count debe ser un entero entre 1 y {MAX_COUNT}")
    duration = body.get("durationMin", 10)
    if isinstance(duration, bool) or not isinstance(duration, (int, float)) or not 0 < duration <= 24 * 60:
        raise ValidationError("durationMin debe ser un número mayor que 0 (máximo 1440)")
    profile = body.get("profile") or None
    if profile is not None and profile not in SUPPORTED_PROFILES:
        raise ValidationError(f"profile debe ser uno de: {', '.join(sorted(SUPPORTED_PROFILES))}")
    options = {"kind": kind, "count": count, "durationMin": duration, "profile": profile,
               "wrongPassword": bool(body.get("wrongPassword"))}
    for name in ("device", "topicDevice"):
        value = body.get(name) or None
        if value is not None and (not isinstance(value, str) or not re.fullmatch(r"[\w.:-]{1,128}", value)):
            raise ValidationError(f"{name} no es un id de dispositivo válido")
        options[name] = value
    raw = body.get("rawPayload")
    if raw is not None and (not isinstance(raw, str) or len(raw) > MAX_RAW_PAYLOAD):
        raise ValidationError(f"rawPayload debe ser texto de hasta {MAX_RAW_PAYLOAD} caracteres")
    options["rawPayload"] = raw or None
    return options


# ---------------------------------------------------------------- runtime

Runner = Callable[[List[str], float, Optional[str]], subprocess.CompletedProcess]


def run_command(args: List[str], timeout: float, stdin: Optional[str] = None) -> subprocess.CompletedProcess:
    return subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout)


class _Cache:
    def __init__(self, seconds: float):
        self._seconds = seconds
        self._lock = threading.Lock()
        self._value = None
        self._at = 0.0

    def get(self):
        with self._lock:
            if self._value is not None and time.monotonic() - self._at < self._seconds:
                return self._value
            return None

    def put(self, value):
        with self._lock:
            self._value, self._at = value, time.monotonic()


class Console:
    def __init__(self, config: ConsoleConfig, runner: Runner = run_command, http=requests,
                 publish: Callable = publish_once, feed_factory=None):
        self.config = config
        self._run = runner
        self._http = http
        self._publish = publish
        self._feed_factory = feed_factory or self._default_feed
        self._brokers_cache = _Cache(CACHE_SECONDS)
        self._token_lock = threading.Lock()
        self._token: Optional[str] = None
        self._extra_secrets: set = set()

    # ---------- secrets ----------

    def scrub(self, text) -> str:
        """Removes every known secret from a message before it is logged or returned."""
        text = str(text)
        for secret in list(self.config.secrets()) + list(self._extra_secrets) + ([self._token] if self._token else []):
            if secret and len(secret) >= 4:
                text = text.replace(secret, "***")
        return text

    # ---------- gcloud ----------

    def _gcloud(self, args: List[str], timeout: float = GCLOUD_TIMEOUT, stdin: Optional[str] = None):
        """Runs gcloud; returns (stdout, error) with the error already trimmed and scrubbed."""
        cmd = ["gcloud", *args, "--project", self.config.gcp_project]
        try:
            proc = self._run(cmd, timeout, stdin)
        except subprocess.TimeoutExpired:
            return None, f"gcloud no respondió en {timeout:.0f} s"
        except FileNotFoundError:
            return None, "gcloud no está instalado o no está en el PATH"
        except OSError as e:
            return None, self.scrub(f"no se pudo ejecutar gcloud: {e}")
        if proc.returncode != 0:
            lines = [l for l in (proc.stderr or "").strip().splitlines() if l.strip()]
            return proc.stdout, self.scrub(lines[-1] if lines else f"gcloud terminó con código {proc.returncode}")[:300]
        return proc.stdout, None

    def _instances(self):
        out, err = self._gcloud(["compute", "instances", "list",
                                 f"--filter=name~^{self.config.name_prefix}-broker-", "--format=json"])
        if err:
            return None, err
        try:
            return parse_instances(out), None
        except (ValueError, AttributeError, TypeError):
            return None, "respuesta de gcloud (instances list) no es JSON válido"

    def _lb_health(self):
        out, err = self._gcloud(["compute", "backend-services", "get-health", self.config.backend_service,
                                 f"--region={self.config.gcp_region}", "--format=json"])
        if err:
            return None, err
        try:
            return parse_backend_health(out), None
        except (ValueError, AttributeError, TypeError):
            return None, "respuesta de gcloud (get-health) no es JSON válido"

    # ---------- backend ----------

    def _sign_in(self) -> str:
        response = self._http.post(f"{self.config.api_url}/api/v1/authentication/sign-in",
                                   json={"username": self.config.admin_email,
                                         "password": self.config.admin_password}, timeout=10)
        if response.status_code != 200:
            raise RuntimeError(f"el inicio de sesión de admin falló (HTTP {response.status_code})")
        token = (response.json() or {}).get("token")
        if not token:
            raise RuntimeError("el inicio de sesión no devolvió un token")
        return token

    def backend_health(self) -> dict:
        """Trimmed /monitoring/health. Raises RuntimeError with a safe message on failure."""
        if not self.config.admin_configured:
            raise LookupError("defina SPOTTRACK_ADMIN_EMAIL y SPOTTRACK_ADMIN_PASSWORD para ver la salud del backend")
        try:
            for attempt in range(2):
                with self._token_lock:
                    if self._token is None:
                        self._token = self._sign_in()
                    token = self._token
                response = self._http.get(f"{self.config.api_url}/api/v1/monitoring/health",
                                          headers={"Authorization": f"Bearer {token}"}, timeout=10)
                if response.status_code in (401, 403) and attempt == 0:
                    with self._token_lock:
                        self._token = None
                    continue
                if response.status_code not in (200, 503):
                    raise RuntimeError(f"el backend respondió HTTP {response.status_code} en /monitoring/health")
                return trim_backend_health(response.json() or {})
        except requests.RequestException as e:
            raise RuntimeError(self.scrub(f"no se pudo contactar al backend: {e.__class__.__name__}")) from None
        except ValueError:
            raise RuntimeError("el backend no respondió JSON") from None
        raise RuntimeError("el backend rechazó el token de admin")

    # ---------- brokers ----------

    def brokers(self, fresh: bool = False) -> dict:
        cached = None if fresh else self._brokers_cache.get()
        if cached is not None:
            return {**cached, "cached": True}
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_inst = pool.submit(self._instances)
            f_lb = pool.submit(self._lb_health)
            f_be = pool.submit(self._safe_backend_health)
            instances, inst_err = f_inst.result()
            lb, lb_err = f_lb.result()
            backend, be_err = f_be.result()
        names = sorted(instances) if instances else self.config.broker_names
        backend_brokers = (backend or {}).get("brokers") or []
        cards = []
        for name in names:
            info = (instances or {}).get(name, {})
            ip = info.get("ip") or (lb or {}).get(name, {}).get("ip")
            match = next((b for b in backend_brokers if ip and re.search(rf"[/@]{re.escape(ip)}:", b.get("brokerUrl") or "")), None)
            cards.append({
                "name": name,
                "vmStatus": info.get("status") or "UNKNOWN",
                "internalIp": ip,
                "lbHealth": (lb or {}).get(name, {}).get("state", "UNKNOWN"),
                "backendConnected": match.get("connected") if match else None,
                "lastError": match.get("lastError") if match else None,
                "backendBrokerUrl": match.get("brokerUrl") if match else None,
            })
        healthy = sum(1 for c in cards if c["lbHealth"] == "HEALTHY")
        result = {
            "fetchedAt": _now_iso(),
            "cached": False,
            "loadBalancer": {"host": self.config.mqtt_host, "port": self.config.mqtt_port,
                             "backendService": self.config.backend_service,
                             "region": self.config.gcp_region,
                             "healthy": healthy, "total": len(cards),
                             "error": lb_err},
            "brokers": cards,
            "backend": {"configured": self.config.admin_configured,
                        "status": (backend or {}).get("status"), "error": be_err},
            "errors": {k: v for k, v in (("instances", inst_err), ("lbHealth", lb_err)) if v},
        }
        self._brokers_cache.put(result)
        return result

    def _safe_backend_health(self):
        if not self.config.admin_configured:
            return None, None
        try:
            return self.backend_health(), None
        except (RuntimeError, LookupError) as e:
            return None, self.scrub(e)

    def _broker_stats(self, name: str, vm_status: Optional[str], minutes: int) -> dict:
        started = time.monotonic()
        base = {"name": name, "vmStatus": vm_status, "counters": {}, "logConnections": None,
                "sysError": None, "source": None, "error": None}
        if vm_status and vm_status != "RUNNING":
            return {**base, "error": f"la VM está {vm_status}: no hay estadísticas", "elapsedMs": 0}
        script = REMOTE_STATS_SCRIPT.replace("__MINUTES__", str(int(minutes))).replace("__CA__", CA_IN_CONTAINER)
        out, err = self._gcloud(["compute", "ssh", name, f"--zone={self.config.gcp_zone}",
                                 "--tunnel-through-iap", "--quiet", "--command=sudo bash -s"],
                                timeout=SSH_TIMEOUT, stdin=script)
        elapsed = int((time.monotonic() - started) * 1000)
        if err and not (out and "@@" in out):
            return {**base, "error": err, "elapsedMs": elapsed}
        parsed = parse_remote_stats(out or "")
        return {**base, **{k: parsed[k] for k in ("counters", "logConnections", "sysError", "source")},
                "error": self.scrub(parsed["error"]) if parsed["error"] else None, "elapsedMs": elapsed}

    def broker_stats(self, minutes: int = 10) -> dict:
        instances, inst_err = self._instances()
        names = sorted(instances) if instances else self.config.broker_names
        with ThreadPoolExecutor(max_workers=max(1, len(names))) as pool:
            futures = [pool.submit(self._broker_stats, n, (instances or {}).get(n, {}).get("status"), minutes)
                       for n in names]
            results = [f.result() for f in futures]
        return {"fetchedAt": _now_iso(), "windowMinutes": minutes, "brokers": results,
                "errors": {"instances": inst_err} if inst_err else {}}

    # ---------- devices / send ----------

    def _default_feed(self):
        from interfaces.simulation_feed_source import SimulationFeedSource
        return SimulationFeedSource(self.config.feed_url, self.config.simulator_token, publisher=None)

    def _feed_devices(self):
        if not self.config.feed_configured:
            raise LookupError("defina SIMULATION_FEED_URL y SIMULATOR_API_TOKEN para usar dispositivos del feed")
        devices = self._feed_factory().fetch()
        self._extra_secrets.update(d.password for d in devices.values())
        return devices

    def devices(self) -> dict:
        devices = self._feed_devices()
        return {"devices": [{"deviceId": d.device_id, "profile": d.profile}
                            for d in sorted(devices.values(), key=lambda d: d.device_id)],
                "profiles": sorted(SUPPORTED_PROFILES), "kinds": list(KINDS)}

    def send(self, options: dict) -> dict:
        device = pick_device(self._feed_devices(), options["device"])
        profile = options["profile"] or device.profile or DEFAULT_PROFILE
        password = "wrong-password" if options["wrongPassword"] else device.password
        attempts = []
        for i in range(1, options["count"] + 1):
            topic, payload = build_message(device.device_id, options["kind"],
                                           int(options["durationMin"] * 60_000), profile,
                                           self.config.topic_prefix, topic_device=options["topicDevice"],
                                           raw_payload=options["rawPayload"])
            started = time.monotonic()
            client_id = f"console-{device.device_id[:8]}-{int(time.time() * 1000) % 10_000_000}-{i}"
            try:
                r = self._publish(self.config.mqtt_host, self.config.mqtt_port, device.username, password,
                                  self.config.ca_cert, client_id, topic, payload, timeout=8.0)
                connected, published = r.connected, r.published
                connect_reason, publish_reason = r.connect_reason, r.publish_reason
            except (OSError, ValueError) as e:
                connected, published = False, False
                connect_reason, publish_reason = self.scrub(f"no se pudo conectar: {e}"), ""
            attempts.append({
                "attempt": i, "status": status_of(connected, published),
                "connected": connected, "published": published,
                "connectReason": self.scrub(connect_reason), "publishReason": self.scrub(publish_reason),
                "topic": topic, "payload": self.scrub(payload),
                "elapsedMs": int((time.monotonic() - started) * 1000),
            })
        return {"deviceId": device.device_id, "profile": profile, "kind": options["kind"],
                "broker": f"{self.config.mqtt_host}:{self.config.mqtt_port}",
                "tls": bool(self.config.ca_cert), "attempts": attempts}

    def public_config(self) -> dict:
        c = self.config
        return {"mqtt": {"host": c.mqtt_host, "port": c.mqtt_port, "tls": bool(c.ca_cert)},
                "feedConfigured": c.feed_configured, "adminConfigured": c.admin_configured,
                "backendApi": c.api_url, "gcpProject": c.gcp_project, "gcpZone": c.gcp_zone,
                "backendService": c.backend_service, "brokerNames": c.broker_names}


# ---------------------------------------------------------------- flask

def create_app(console: Optional[Console] = None) -> Flask:
    console = console or Console(ConsoleConfig.from_env())
    app = Flask(__name__, static_folder=None)
    app.config["console"] = console

    def error(message, status):
        return jsonify({"error": console.scrub(message)}), status

    @app.get("/")
    def index():
        return send_from_directory(STATIC_DIR, "index.html")

    @app.get("/api/config")
    def config():
        return jsonify(console.public_config())

    @app.get("/api/brokers")
    def brokers():
        return jsonify(console.brokers(fresh=request.args.get("fresh") == "1"))

    @app.get("/api/brokers/stats")
    def broker_stats():
        try:
            minutes = int(request.args.get("minutes", 10))
        except ValueError:
            return error("minutes debe ser un entero", 400)
        return jsonify(console.broker_stats(max(1, min(minutes, 120))))

    @app.get("/api/devices")
    def devices():
        try:
            return jsonify({"configured": True, **console.devices()})
        except LookupError as e:
            return jsonify({"configured": False, "error": str(e), "devices": [],
                            "profiles": sorted(SUPPORTED_PROFILES), "kinds": list(KINDS)}), 503
        except FeedError as e:
            return error(str(e), 502)

    @app.post("/api/send")
    def send():
        try:
            options = validate_send(request.get_json(silent=True))
        except ValidationError as e:
            return error(str(e), 400)
        try:
            return jsonify(console.send(options))
        except LookupError as e:
            return error(str(e), 503)
        except FeedError as e:
            return error(str(e), 502)
        except ValueError as e:  # unknown device, bad duration...
            return error(str(e), 400)

    @app.get("/api/backend-health")
    def backend_health():
        try:
            return jsonify(console.backend_health())
        except LookupError as e:
            return jsonify({"configured": False, "error": str(e)}), 503
        except RuntimeError as e:
            return error(str(e), 502)

    @app.errorhandler(Exception)
    def unexpected(e):
        from werkzeug.exceptions import HTTPException
        if isinstance(e, HTTPException):
            return error(e.description or e.name, e.code)
        logger.error("Unexpected error: %s", console.scrub(e))
        return error("error interno de la consola", 500)

    return app


def run(host: str = "127.0.0.1", port: int = DEFAULT_PORT):
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise SystemExit("the broker console only binds to localhost (127.0.0.1)")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    app = create_app()
    print(f"Consola de brokers en http://{host}:{port}/  (Ctrl+C para salir)")
    app.run(host=host, port=port, threaded=True, debug=False)


if __name__ == "__main__":
    run(port=int(os.environ.get("CONSOLE_PORT", DEFAULT_PORT)))

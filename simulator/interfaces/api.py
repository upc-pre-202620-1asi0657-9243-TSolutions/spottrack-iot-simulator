import logging
import threading
import time
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request

from interfaces.rate_controlled_publisher import RateControlledTelemetryPublisher
from model.occupancy import FREE, OCCUPIED, OccupancySampler
from model.simulation_feed import FeedError

logger = logging.getLogger(__name__)


class SimulatorApi:
    """Expone los endpoints de control/monitoreo y controla el loop de emisión de señales."""

    def __init__(
        self,
        sampler: OccupancySampler,
        publisher: RateControlledTelemetryPublisher,
        backend_devices_url=None,
        emit_interval_seconds: int = 8,
        heartbeat_interval_seconds: int = 10,
        initial_device_ids=None,
        device_feed=None,
    ):
        self._sampler = sampler
        self._publisher = publisher
        self._backend_devices_url = backend_devices_url
        self._emit_interval_seconds = emit_interval_seconds
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        # paired devices start loaded: they do not depend on the backend's device list
        self._device_ids = list(initial_device_ids or [])
        self._paired = bool(self._device_ids)
        # simulation feed: the backend decides which devices publish (gyms with simulated traffic)
        self._device_feed = device_feed
        self._started_at = datetime.now(timezone.utc)
        self._last_update_at = None
        self._last_update_error = None
        self._loop_enabled = threading.Event()
        self._loop_enabled.set()
        self._heartbeat_enabled = threading.Event()
        self._heartbeat_enabled.set()
        self._app = Flask(__name__)
        self._register_routes()

    # ---------- devices ----------

    @property
    def device_source(self) -> str:
        if self._paired:
            return "pairing"
        if self._device_feed is not None:
            return "feed"
        return "backend" if self._backend_devices_url else "manual"

    def _load_devices(self, device_ids):
        self._device_ids = list(device_ids)
        self._publisher.set_devices(self._device_ids)
        self._last_update_at = datetime.now(timezone.utc).isoformat()

    def _fetch_devices(self):
        response = requests.get(self._backend_devices_url, timeout=5)
        response.raise_for_status()
        data = response.json()
        return [d["deviceId"] for d in data]

    # ---------- routes ----------

    def _register_routes(self):
        app = self._app

        @app.route("/health", methods=["GET"])
        def health():
            return jsonify({
                "status": "ok",
                "uptimeSeconds": round((datetime.now(timezone.utc) - self._started_at).total_seconds(), 1),
                "mqttConnected": self._publisher.is_connected,
                "loopRunning": self._loop_enabled.is_set(),
                "heartbeatRunning": self._heartbeat_enabled.is_set(),
                "deviceCount": len(self._device_ids),
            }), 200

        @app.route("/update", methods=["POST"])
        def update_devices():
            if self._paired:
                return jsonify({"status": "error", "message": "devices come from the pairing QR"}), 409
            if self._device_feed is not None:
                # poll the simulation feed now instead of waiting for the next tick
                try:
                    self._device_feed.refresh()
                except FeedError as e:
                    return jsonify({"status": "error", "message": str(e)}), 502
                return jsonify({"status": "ok", "count": len(self._device_ids), "deviceIds": self._device_ids}), 200
            if not self._backend_devices_url:
                return jsonify({"status": "error", "message": "no device source configured: set "
                                "SIMULATION_FEED_URL (+ SIMULATOR_API_TOKEN) or BACKEND_DEVICES_URL"}), 409
            try:
                self._load_devices(self._fetch_devices())
                self._last_update_error = None
                return jsonify({"status": "ok", "count": len(self._device_ids), "deviceIds": self._device_ids}), 200
            except (requests.RequestException, ValueError, KeyError, TypeError) as e:
                self._last_update_error = str(e)
                logger.error("Device update from %s failed: %s", self._backend_devices_url, e)
                return jsonify({"status": "error", "message": str(e)}), 500

        @app.route("/status", methods=["GET"])
        def status():
            return jsonify({"deviceCount": len(self._device_ids), "deviceIds": self._device_ids}), 200

        @app.route("/devices", methods=["PUT"])
        def set_devices():
            """Carga ids de dispositivos a mano (útil para probar sin el backend)."""
            if self._paired:
                return jsonify({"status": "error", "message": "devices come from the pairing QR"}), 409
            if self._device_feed is not None:
                return jsonify({"status": "error", "message": "devices come from the simulation feed"}), 409
            body = request.get_json(silent=True) or {}
            device_ids = body.get("deviceIds")
            if not isinstance(device_ids, list) or not all(isinstance(d, str) for d in device_ids):
                return jsonify({"status": "error", "message": "deviceIds must be a list of strings"}), 400
            self._load_devices(device_ids)
            return jsonify({"status": "ok", "count": len(self._device_ids), "deviceIds": self._device_ids}), 200

        @app.route("/stats", methods=["GET"])
        def stats():
            return jsonify({
                "uptimeSeconds": round((datetime.now(timezone.utc) - self._started_at).total_seconds(), 1),
                "startedAt": self._started_at.isoformat(),
                "emitIntervalSeconds": self._emit_interval_seconds,
                "loopRunning": self._loop_enabled.is_set(),
                "heartbeatIntervalSeconds": self._heartbeat_interval_seconds,
                "heartbeatRunning": self._heartbeat_enabled.is_set(),
                "backendDevicesUrl": self._backend_devices_url,
                "deviceCount": len(self._device_ids),
                "deviceIds": self._device_ids,
                "deviceSource": self.device_source,
                "simulationFeed": self._device_feed.stats() if self._device_feed is not None else None,
                "lastUpdateAt": self._last_update_at,
                "lastUpdateError": self._last_update_error,
                "stateChangeProbability": self._sampler.change_probability,
                "rateControl": self._publisher.rate_stats(),
                "mqtt": self._publisher.stats(),
            }), 200

        @app.route("/signals", methods=["GET"])
        def signals():
            try:
                limit = int(request.args.get("limit", 10))
            except ValueError:
                return jsonify({"status": "error", "message": "limit must be an integer"}), 400
            limit = max(1, min(limit, 50))
            return jsonify({"signals": self._publisher.recent_signals(limit)}), 200

        @app.route("/readings", methods=["GET"])
        def readings():
            """Last sampled readings and what the filter/window did with each one."""
            try:
                limit = int(request.args.get("limit", 10))
            except ValueError:
                return jsonify({"status": "error", "message": "limit must be an integer"}), 400
            limit = max(1, min(limit, 50))
            return jsonify({"readings": self._publisher.recent_readings(limit)}), 200

        @app.route("/emit", methods=["POST"])
        def emit():
            """Fuerza una lectura sin esperar al loop; pasa igual por el filtro y la ventana."""
            body = request.get_json(silent=True) or {}
            device_id = body.get("deviceId")
            if device_id is not None and not isinstance(device_id, str):
                return jsonify({"status": "error", "message": "deviceId must be a string"}), 400
            state = body.get("state")
            if state is not None and state not in (FREE, OCCUPIED):
                return jsonify({"status": "error", "message": f"state must be '{FREE}' or '{OCCUPIED}'"}), 400
            try:
                record = self._emit_once(device_id, state)
            except ValueError as e:
                return jsonify({"status": "error", "message": str(e)}), 409
            signal = record["signal"]
            status = "error" if signal is not None and not signal["accepted"] else "ok"
            return jsonify({"status": status, "decision": record["decision"],
                            "reading": record, "signal": signal}), 200

        @app.route("/loop", methods=["POST"])
        def loop_control():
            body = request.get_json(silent=True) or {}
            action = body.get("action")
            if action == "start":
                self._loop_enabled.set()
            elif action == "stop":
                self._loop_enabled.clear()
            else:
                return jsonify({"status": "error", "message": "action must be 'start' or 'stop'"}), 400
            return jsonify({"status": "ok", "loopRunning": self._loop_enabled.is_set()}), 200

        @app.route("/heartbeat", methods=["POST"])
        def heartbeat_control():
            """Pausa los heartbeats para simular sensores caidos sin apagar el simulador."""
            body = request.get_json(silent=True) or {}
            action = body.get("action")
            if action == "start":
                self._heartbeat_enabled.set()
            elif action == "stop":
                self._heartbeat_enabled.clear()
            else:
                return jsonify({"status": "error", "message": "action must be 'start' or 'stop'"}), 400
            return jsonify({"status": "ok", "heartbeatRunning": self._heartbeat_enabled.is_set()}), 200

    # ---------- emission ----------

    def _emit_once(self, device_id=None, state=None):
        reading = self._sampler.sample(self._device_ids, device_id=device_id, state=state)
        return self._publisher.publish_reading(reading)

    def _simulation_loop(self):
        while True:
            try:
                if self._loop_enabled.is_set() and self._device_ids:
                    self._emit_once()
            except Exception as e:  # el loop nunca debe morir por una señal fallida
                logger.exception("Simulation loop error: %s", e)
            time.sleep(self._emit_interval_seconds)

    def _heartbeat_loop(self):
        """Cada device reporta que sigue vivo, aunque el loop de señales este pausado."""
        while True:
            try:
                if self._heartbeat_enabled.is_set():
                    for device_id in list(self._device_ids):
                        self._publisher.publish_heartbeat(device_id)
            except Exception as e:  # el loop nunca debe morir por un heartbeat fallido
                logger.exception("Heartbeat loop error: %s", e)
            time.sleep(self._heartbeat_interval_seconds)

    def run(self, host: str = "127.0.0.1", port: int = 5000):
        self._publisher.connect()
        if self._device_ids:
            self._load_devices(self._device_ids)
        if self._device_feed is not None:
            self._device_feed.start(on_devices=self._load_devices)
        threading.Thread(target=self._simulation_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        logger.info("Simulator API listening on %s:%s", host, port)
        self._app.run(host=host, port=port)

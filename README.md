# spottrack-iot-simulator

IoT simulator for the spottrack app. It asks the backend which sensors should get
simulated traffic, generates random occupancy for them and publishes it to the MQTT
brokers (TLS, one login per sensor), exposing an HTTP API plus a CLI to check how it
is running and whether the signals were actually sent.

Motion only reaches the backend through this IoT path: the web app has no manual
"simulate motion" buttons. An admin turns on **Simulated traffic** for a gym on the
`/iot` page, the backend adds that gym's sensors to the simulation feed, and the
simulator picks them up on its next poll (within `FEED_POLL_SECONDS`, 30 s by default).

## Install

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Run

```bash
python simulator/cli.py serve                     # or: python simulator/main.py
```

Configuration comes from flags or environment variables:

| Variable | Flag | Default |
|---|---|---|
| `SIMULATION_FEED_URL` | `--feed-url` | — (e.g. `https://<backend>/api/v1/monitoring/simulation/devices`) |
| `SIMULATOR_API_TOKEN` | `--simulator-token` | — (required with the feed, sent as `X-Simulator-Token`) |
| `FEED_POLL_SECONDS` | `--feed-poll-seconds` | `30` |
| `MQTT_HOST` | `--mqtt-host` | `localhost` |
| `MQTT_PORT` | `--mqtt-port` | `1883` (the dev brokers listen on **8883, TLS**) |
| `MQTT_CA_CERT` | `--ca-cert` | — (plain TCP) |
| `MQTT_CA_CERT_B64` | — | — (base64 of the CA PEM, used when `MQTT_CA_CERT` is not set) |
| `MQTT_TOPIC_PREFIX` | `--topic-prefix` | `sensors` |
| `SIMULATOR_HOST` | `--host` | `127.0.0.1` (address of the HTTP API) |
| `SIMULATOR_PORT` | `--port` | `5000` |
| `EMIT_INTERVAL_SECONDS` | `--interval` | `8` |
| `HEARTBEAT_INTERVAL_SECONDS` | `--heartbeat-interval` | `10` |
| `MIN_PUBLISH_WINDOW_MS` | `--min-window-ms` | `10000` |
| `STATE_CHANGE_PROBABILITY` | `--state-change-probability` | `0.3` |
| — | `--min-duration-min` / `--max-duration-min` | `5` / `20` |
| `PAIRING_JSON` | `--pairing-json` (repeatable) | — |
| `MQTT_CREDENTIALS_FILE` | `--credentials-file` (legacy) | — |
| `BACKEND_DEVICES_URL` | `--backend-url` (legacy) | — (no default: the old `/api/devices` endpoint is gone) |

Device sources (use only one): the **simulation feed** (recommended), one or more
**pairing QRs**, or a **credentials file** (legacy). Without any of them, devices can
be loaded by hand with `devices A-1 A-2` (anonymous MQTT), or from `BACKEND_DEVICES_URL`
with `update` if you point it at an endpoint returning `[{"deviceId": "..."}]`.

Signals and heartbeats are published with **QoS 1**. Each `ACTIVATED` signal carries a
`durationMs` between 5 and 20 minutes, which the backend uses as the machine's activity
window; heartbeats are never counted as motion.

The MQTT connection is made in the background: if the broker is down the simulator
still starts, keeps retrying and reconnects on its own. Signals published while
disconnected are counted as failed and shown as such by the CLI.

### Simulation feed (recommended)

```bash
# CA of the brokers (spottrack-platform/infra/terraform)
./tf.sh dev output -raw mqtt_ca_cert > mqtt-ca.crt

SIMULATION_FEED_URL=https://<backend>/api/v1/monitoring/simulation/devices \
SIMULATOR_API_TOKEN=<token configured in the backend> \
MQTT_HOST=<broker host> MQTT_PORT=8883 MQTT_CA_CERT=mqtt-ca.crt \
  python simulator/cli.py serve
```

Every `FEED_POLL_SECONDS` the simulator calls the feed with the header
`X-Simulator-Token` and gets the sensors of the gyms with simulated traffic enabled:

```json
[{"deviceId": "SENSOR-001", "username": "SENSOR-001", "password": "...", "payloadProfile": "default"}]
```

* a new entry opens its own MQTT connection (TLS to `MQTT_HOST:MQTT_PORT` with `username`/`password`)
  and starts publishing heartbeats and occupancy in its `payloadProfile`;
* an entry that disappears (the admin turned the toggle off) is disconnected and forgotten;
* an entry whose password or profile changed reconnects with the new values;
* if a poll fails (backend down, `401` wrong token, `503` feed not configured, malformed
  body) the current devices are kept and the error shows in `stats` (`feed error`).

`update` polls the feed right away; `devices` answers 409 because the backend decides the
devices. Passwords and the token are never logged nor returned by the API.

### Pairing by QR (TA-04)

Instead of passwords taken from Terraform outputs, a sensor gets its credentials
and payload profile from the pairing QR issued by the backend
(`POST /api/v1/monitoring/motion-sensors/<id>/pairing`, ADMIN, optional body
`{"payloadProfile":"compact-emulator"}`). Pass the response's `payloadJson`
(the exact QR text, format v2) to the simulator:

```bash
# CA of the brokers (spottrack-platform/infra/terraform)
./tf.sh dev output -raw mqtt_ca_cert > mqtt-ca.crt

PAIRING_JSON="$(jq -r .payloadJson pairing.json)" \
  python simulator/cli.py serve --ca-cert mqtt-ca.crt
# several sensors: --pairing-json '<payloadJson 1>' --pairing-json '<payloadJson 2>'
```

Before connecting, the simulator checks the QR like a device would and **does not
connect** (exit code 2, `Pairing rejected: ...`) when:

* the JSON is malformed, a field is missing or `v` is not `2`;
* `exp` already passed (`QR expired`);
* `profile` is not one it can publish (`default`, `compact-emulator`);
* the SHA-256 of `--ca-cert` (DER) does not match `caSha256` (`CA not recognised`),
  or no CA was given.

If the QR is valid, it connects over TLS to the `host:port` from the QR (`--mqtt-host`/`--mqtt-port`
are ignored) as user `deviceId` with password `secret`, and publishes heartbeats and
signals in the QR's `profile`. The first heartbeat makes the backend mark the pairing as `USED`.
Paired devices are fixed: `update` and `devices` answer 409 because the backend's
device list is not used. The secret is never logged nor returned by the API.
`--pairing-json` and `--credentials-file` cannot be used together.

`--credentials-file` (`{device_id: password}` from `terraform output mqtt_device_credentials`)
is **legacy**, only for brokers in `static` mode.

### Payload profiles

| Profile | `sensors/<id>/signal` | `sensors/<id>/heartbeat` |
|---|---|---|
| `default` | `{"deviceId","signalType","durationMs","timestamp"}` | `{"deviceId","timestamp"}` |
| `compact-emulator` | `{"dev","sig":"mv","dur"(seconds),"ts"}` | `{"dev","sig":"hb","ts"}` |

Devices without a pairing (or a feed `payloadProfile`) use `default`.

Signals in the `default` profile are published to `sensors/<deviceId>/signal` as:

```json
{"deviceId": "SENSOR-001", "signalType": "ACTIVATED", "durationMs": 585000, "timestamp": "2026-09-02T05:19:41+00:00"}
```

### Heartbeat

Every loaded device also publishes a sign of life to `sensors/<deviceId>/heartbeat`
every `HEARTBEAT_INTERVAL_SECONDS`, independently of the signal loop:

```json
{"deviceId": "SENSOR-001", "timestamp": "2026-09-02T05:19:41+00:00"}
```

The backend marks a sensor as disconnected when it stops receiving heartbeats (and
signals) for its timeout (30s by default), and back online on the next one. To see
a sensor go offline, stop the simulator, or pause both loops without stopping it:

```bash
python simulator/cli.py heartbeat stop
python simulator/cli.py loop stop
```

### Rate control (Iteration 4, DDR-10)

Each loop tick samples one sensor, which reports `free` or `occupied`; most samples
repeat the previous state (`STATE_CHANGE_PROBABILITY` / `--state-change-probability`,
0.3 by default, is the chance that a sample flips it). Every reading goes through
`RateControlledTelemetryPublisher`, which wraps the MQTT publisher:

1. **State-Change Data Filtering** (`StateTransitionFilter`): it keeps the last
   published state of each sensor and drops the readings that do not change it.
2. **Manage Sampling Rate**: a transition that arrives less than
   `MIN_PUBLISH_WINDOW_MS` / `--min-window-ms` (10000 by default) after that sensor's
   previous publication is dropped. The state is not committed, so the next sample
   with the same state goes through once the window has passed.

A transition to `occupied` is published as the same `ACTIVATED` signal as before,
so the backend's telemetry contract does not change. A transition to `free` only
updates the sensor's state: the contract has no message for it. Heartbeats bypass
the filter and the window and keep going out every `HEARTBEAT_INTERVAL_SECONDS`.

`stats` and `watch` show how many readings were sampled, published and suppressed
by the filter and by the window (in `/stats` under `rateControl`), and `readings`
lists the last readings with the decision taken for each:

```
WHEN       DEVICE                 STATE     DECISION
16:25:17   S-1                    occupied  suppressed-by-filter
16:25:16   S-1                    occupied  published
16:25:15   S-2                    free      suppressed-by-window (1999ms left)
16:25:13   S-1                    free      state-changed
```

## Tests

```bash
pip install pytest
python -m pytest            # or: python -m unittest discover -s tests
```

## CLI

All commands except `serve` and `listen` talk to a running simulator over HTTP.
Point them somewhere else with `--url` or `SIMULATOR_URL` (e.g. the VM's address);
add `--json` to any of them for the raw response.

```bash
python simulator/cli.py health            # is it alive, is MQTT connected, is the loop running
python simulator/cli.py stats             # full picture: devices, loop, broker, sent/failed counters
python simulator/cli.py signals -n 20     # last signals: sent ok / FAIL, and whether the broker acked
python simulator/cli.py watch             # live dashboard (stats + last signals), refreshed every 2s
python simulator/cli.py status            # devices currently loaded
python simulator/cli.py update            # poll the simulation feed now (or the legacy device list)
python simulator/cli.py devices A-1 A-2   # load device ids by hand, to test without the backend
python simulator/cli.py readings -n 20    # last readings: published / suppressed by filter or window
python simulator/cli.py emit              # sample one reading now (goes through filter and window)
python simulator/cli.py emit --device-id A-1 --state occupied
python simulator/cli.py loop stop|start   # pause / resume the automatic emission
python simulator/cli.py heartbeat stop|start  # pause / resume the device heartbeats
python simulator/cli.py listen            # subscribe to the broker and print the signals as they arrive
```

`signals` is the direct answer to "did the publisher really send anything":

```
WHEN       DEVICE                  DURATION  SENT   ACK    TOPIC
05:19:41   SENSOR-A                    585s  ok     ok     sensors/SENSOR-A/signal
05:19:39   SENSOR-A                    918s  FAIL   ...    sensors/SENSOR-A/signal
    error: The client is not currently connected.
```

* `SENT` — the client accepted the publish (broker reachable).
* `ACK` — paho confirmed the message left the client towards the broker.
* `listen` is the independent check: it connects to the broker as a subscriber, so
  whatever it prints really made it across the network.

## HTTP API

| Method | Path | Description |
|---|---|---|
| GET | `/health` | liveness, MQTT connection, loop state |
| GET | `/status` | devices currently loaded |
| GET | `/stats` | simulator + MQTT publisher counters |
| GET | `/signals?limit=N` | last published signals (max 50) |
| POST | `/update` | poll the simulation feed now (or the legacy `BACKEND_DEVICES_URL`) |
| PUT | `/devices` | `{"deviceIds": [...]}` — set devices manually |
| GET | `/readings?limit=N` | last sampled readings and the filter/window decision (max 50) |
| POST | `/emit` | `{"deviceId": "...", "state": "free"\|"occupied"}` (both optional) — sample one reading now |
| POST | `/loop` | `{"action": "start"\|"stop"}` |
| POST | `/heartbeat` | `{"action": "start"\|"stop"}` — pause / resume heartbeats |

## Running on the VM (Docker)

The image runs `python simulator/cli.py serve` as a non-root user. Configuration lives in
`/etc/spottrack-simulator.env` on the VM (readable by root only, it holds the token):

```bash
sudo install -m 600 /dev/null /etc/spottrack-simulator.env
sudo tee /etc/spottrack-simulator.env >/dev/null <<'ENV'
SIMULATION_FEED_URL=https://136-112-111-65.sslip.io/api/v1/monitoring/simulation/devices
SIMULATOR_API_TOKEN=<token configured in the backend>
FEED_POLL_SECONDS=30
MQTT_HOST=<broker host>
MQTT_PORT=8883
MQTT_CA_CERT_B64=<output of: base64 -w0 mqtt-ca.crt>
ENV
```

Then build and (re)start the `spottrack-simulator` container (`--restart=always`):

```bash
curl -fsSL https://raw.githubusercontent.com/upc-pre-202620-1asi0657-9243-TSolutions/spottrack-iot-simulator/develop/deploy/run-on-vm.sh | bash
# or, from a clone: ./deploy/run-on-vm.sh   (BRANCH=..., APP_DIR=..., ENV_FILE=... to override)
```

The script pulls the repo into `~/spottrack-iot-simulator`, builds `spottrack-simulator:latest`
and publishes the API **only on `127.0.0.1:5000`**: it has no authentication and Flask's
development server is not meant for public traffic. Monitor it from the VM, or through an
SSH tunnel from your machine:

```bash
docker logs -f spottrack-simulator
docker exec spottrack-simulator python simulator/cli.py stats

ssh -L 5000:127.0.0.1:5000 <vm>        # then, locally:
python simulator/cli.py watch
```

Without Docker, the same works from a venv: `SIMULATOR_HOST` defaults to `127.0.0.1`, so
the API stays local unless you set it to `0.0.0.0` on purpose.

## Sending a single test signal (`send`)

`send` acts as one device and publishes one signal straight to the broker, without the simulator
API, the occupancy model or the rate control. Use it to check the chain device → load balancer →
broker → backend, or to probe the broker rules. It connects with MQTT 5 and QoS 1, so the broker's
answer (CONNACK / PUBACK reason) is printed. Exit code: 0 sent, 1 refused or rejected, 2 usage error.

```bash
CA=ca.pem   # ./tf.sh dev output -raw mqtt_ca_cert > ca.pem (spottrack-platform/infra/terraform)
LB="--mqtt-host 136.112.191.38 --mqtt-port 8883 --ca-cert $CA"

# take the first device of the simulation feed (SIMULATION_FEED_URL + SIMULATOR_API_TOKEN) and send motion
python simulator/cli.py send motion $LB --duration-min 10
python simulator/cli.py send heartbeat $LB --device <deviceId>
python simulator/cli.py send motion $LB --profile compact-emulator        # other vendor format

# security probes (all must fail)
python simulator/cli.py send $LB --username fake --password x               # unknown device: REFUSED
python simulator/cli.py send $LB --wrong-password                           # wrong secret: REFUSED
python simulator/cli.py send $LB --topic-device <otherDeviceId>             # ACL: REJECTED (Not authorized)
python simulator/cli.py send $LB --payload '{not json'                      # backend counts it as rejected
```

## Consola de brokers

Página local (`simulator/console/index.html` + `simulator/console/server.py`, Flask) para probar los
brokers MQTT en una demo de clase: estado de las 3 VMs, salud en el balanceador, contadores de cada
Mosquitto, envío de señales de prueba y salud del backend. Escucha **solo en 127.0.0.1** (puerto 5050
por defecto) y nunca devuelve ni registra secretos (token del feed, contraseñas de dispositivos, contraseña
de admin, JWT).

Requisitos: `gcloud` autenticado con acceso al proyecto (lectura de Compute y SSH por IAP a las VMs) y la CA
de los brokers para hablar TLS con el balanceador.

```bash
export SIMULATION_FEED_URL=https://136-112-111-65.sslip.io/api/v1/monitoring/simulation/devices
export SIMULATOR_API_TOKEN="$(gcloud secrets versions access latest --secret=spottrack-dev-simulator-api-token)"
export MQTT_HOST=136.112.191.38 MQTT_PORT=8883
export MQTT_CA_CERT=ca.pem        # ./tf.sh dev output -raw mqtt_ca_cert > ca.pem (o MQTT_CA_CERT_B64)
# opcional, para el panel «Salud del backend» y la columna «Backend» de cada broker:
export SPOTTRACK_ADMIN_EMAIL=admin@... SPOTTRACK_ADMIN_PASSWORD=...
# opcionales: SPOTTRACK_API (https://136-112-111-65.sslip.io), GCP_PROJECT (spottrack-507400),
#             GCP_ZONE (us-central1-a), CONSOLE_PORT (5050)

python simulator/cli.py console          # o: python simulator/console/server.py
# abrir http://127.0.0.1:5050/
```

Qué muestra cada panel:

* **Brokers** (una tarjeta por VM): `VM` = estado de la instancia (`gcloud compute instances list`);
  `Balanceador` = `HEALTHY`/`UNHEALTHY`/`UNKNOWN` según `gcloud compute backend-services get-health
  spottrack-dev-mqtt-backend` (una VM apagada sale `UNKNOWN`); `Backend` = si el backend tiene su
  suscripción a ese broker conectada (de `/api/v1/monitoring/health`, solo con credenciales de admin) y
  su último error. Arriba, el resumen del balanceador (`n/3 HEALTHY`). Se consulta en paralelo y se guarda
  10 s en caché; «Actualizar» fuerza una lectura nueva y «Auto (10 s)» refresca solo.
* **Contadores $SYS** (botón aparte): por cada VM encendida abre `gcloud compute ssh --tunnel-through-iap` y
  lee `$SYS/broker/messages/received|sent`, `$SYS/broker/publish/messages/received`,
  `$SYS/broker/clients/connected` y `$SYS/broker/uptime` con `mosquitto_sub` dentro del contenedor
  `mosquitto`. El `+n` junto a cada número es la diferencia con la lectura anterior. Siempre cuenta además
  las líneas «New client connected» del log de los últimos 10 minutos, rotulado **conexiones (log)**: es lo
  que queda cuando `$SYS` no está permitido (el rol `admin` de dynsec se reduce a `$CONTROL/#` en
  `broker-startup.sh`, así que lo normal es ver «$SYS no permitido» y usar el conteo del log). Un error en un
  broker se muestra en su tarjeta sin tumbar las demás.
* **Enviar señal**: se conecta como un dispositivo del feed de simulación (sus credenciales) **a través del
  balanceador**, MQTT 5 + QoS 1, y publica `motion` o `heartbeat` 1 a 20 veces. Opciones para las pruebas
  de seguridad: contraseña incorrecta, tópico de otro dispositivo y payload crudo. Cada intento muestra:
  * `SENT`: el broker aceptó la conexión y confirmó la publicación (PUBACK). Un payload inválido llega como
    `SENT`; quien lo rechaza es el backend (aparece en «señales rechazadas»).
  * `REFUSED`: el broker rechazó la conexión (CONNACK: credenciales malas) o no se pudo llegar.
  * `REJECTED`: conectó pero el broker rechazó la publicación (PUBACK `Not authorized`, ACL) o no hubo PUBACK.
* **Salud del backend**: `status` (`UP`/`DEGRADED`/`DOWN`), conexión a cada broker, total de señales
  rechazadas por perfil y la última rechazada. Sin `SPOTTRACK_ADMIN_EMAIL/PASSWORD` responde 503 con un
  mensaje claro.

Cómo se obtiene la contraseña del admin de dynsec para `$SYS`: **nunca pasa por la laptop**. El script
remoto va por stdin (`--command "sudo bash -s"`), así no aparece en `ps`; en la VM (Container-Optimized OS,
sin gcloud) lee el secreto `spottrack-dev-mqtt-broker-users` con el token de la cuenta de servicio de la VM
(igual que `broker-startup.sh`) y toma la línea de `spottrack-dynsec-admin`. Se la pasa a `docker exec` como
variable heredada (`-e MQ_PW`, sin valor en la línea de comandos) y a `mosquitto_sub` mediante un archivo de
opciones temporal (`$XDG_CONFIG_HOME/mosquitto_sub`), no con `-P`.

Limitaciones:

* Los contadores `$SYS` son de cada broker **desde su último arranque**; al reiniciar una VM vuelven a 0.
* El balanceador TCP elige el broker por **hash de la conexión**: desde la consola no se puede escoger a
  qué broker llega un envío. Para ver a cuál llegó, comparar los deltas de los contadores antes y después.
* Los contadores van por SSH a través de IAP: tardan varios segundos (hasta ~25 s por broker, en paralelo)
  y la primera vez `gcloud` puede generar la clave SSH. Con las VMs apagadas no se intenta el SSH.
* Es una herramienta de desarrollo (servidor de Flask), solo para uso local.

import asyncio
import copy
import logging
import signal
import time
from typing import Any, Callable, Dict, Optional, Set, Tuple

import aiohttp

from wb_welrok_relay import config, wbmqtt
from wb_welrok_relay.config import CONTROLS_CONFIG, DeviceConfig
from wb_welrok_relay.mqtt_client import MQTTClient

logger = logging.getLogger(__name__)

TELEMETRY_POLL_INTERVAL = 15
PARAMS_POLL_INTERVAL = 60
CMD_DEBOUNCE_DELAY = 0.5


class RelayDevice:
    def __init__(self, properties: DeviceConfig, mqtt_server_uri: str, root_mqtt: MQTTClient):
        self._root_mqtt = root_mqtt
        self._id = properties.device_id
        self._title = properties.device_title
        self._sn = properties.serial_number
        self._ip = properties.device_ip
        self._model = properties.device_model
        self._mqtt_enable = properties.mqtt_enable
        self._url = f"http://{properties.device_ip}/api.cgi"
        self._controls_config = copy.deepcopy(CONTROLS_CONFIG.get(self._model, CONTROLS_CONFIG["ms"]))
        if self._model == "ms":
            if properties.inverted_telemetry:
                if "Relay" in self._controls_config:
                    self._controls_config["Relay"]["invert_telemetry"] = True
                if "Load" in self._controls_config:
                    self._controls_config["Load"]["invert_telemetry"] = True
                logger.debug("MS inverted_telemetry enabled for %s (Relay + Load)", properties.device_id)
            if properties.inverted_cmd:
                if "Relay" in self._controls_config:
                    self._controls_config["Relay"]["invert"] = True
                logger.debug("MS inverted_cmd enabled for %s (Relay)", properties.device_id)

        self._mqtt = MQTTClient(self._title, mqtt_server_uri)
        self._mqtt.user_data_set(self)
        self._mqtt_pub_base_topic = f"{properties.inner_mqtt_pubprefix}{properties.inner_mqtt_client_id}/set/"
        self._mqtt_sub_base_topic = f"{properties.inner_mqtt_subprefix}{properties.inner_mqtt_client_id}/get/"
        self._subscribed_topics: Set[str] = set()

        self._wb_device: Optional[wbmqtt.Device] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.__session: Optional[aiohttp.ClientSession] = None

        self._telemetry_failures = 0
        self._params_failures = 0
        self._error_state: Optional[bool] = None
        self._ms_type_codes: Dict[int, int] = {}

        self._cmd_event: asyncio.Event = asyncio.Event()
        self._cmd_pending: Dict[int, str] = {}
        self._poll_event: asyncio.Event = asyncio.Event()
        self._pending_params: Dict[int, Tuple[str, float]] = {}

        logger.debug("Add relay device id=%s sn=%s model=%s", self._id, self._sn, self._model)

    @property
    def id(self) -> str:
        return self._id

    @property
    def title(self) -> str:
        return self._title

    @property
    def sn(self) -> str:
        return self._sn

    def _session(self) -> aiohttp.ClientSession:
        if self.__session is None or self.__session.closed:
            self.__session = aiohttp.ClientSession()
        return self.__session

    async def close_session(self) -> None:
        if self.__session and not self.__session.closed:
            await self.__session.close()

    def _create_wb_controls(self) -> None:
        wbmqtt.remove_topics_by_device_prefix(self._root_mqtt, self._id)
        self._wb_device = wbmqtt.Device(
            mqtt_client=self._root_mqtt,
            device_mqtt_name=self._id,
            device_title=self._title,
            driver_name="wb-mqtt-welrok-relay",
        )
        for control_name, control_cfg in self._controls_config.items():
            meta = wbmqtt.ControlMeta(**control_cfg["meta"])
            initial_value = control_cfg.get("const_value", "")
            self._wb_device.create_control(control_name, meta, initial_value)
            if not control_cfg["meta"].get("read_only", False):
                self._wb_device.add_control_message_callback(
                    control_name,
                    self._make_wb_command_handler(control_name, control_cfg.get("param")),
                )
        logger.info("WB device controls created for %s", self._id)

    def _remove_wb_controls(self) -> None:
        if self._wb_device:
            self._wb_device.remove_device()
            self._wb_device = None

    def _update_control(self, name: str, value: str) -> None:
        logger.debug("[WB-MQTT] >>> device=%s  control=%s  value=%s", self._id, name, value)
        if self._wb_device:
            self._wb_device.set_control_value(name, value)

    def _set_error_state(self, error: bool) -> None:
        if self._error_state == error:
            return
        self._error_state = error
        logger.info("Error state changed for %s: %s", self._id, error)
        if self._wb_device:
            for name in self._wb_device.get_controls_list():
                self._wb_device.set_control_error(name, "r" if error else None)
            if not error:
                self._wb_device.republish_all_values()

    def _make_wb_command_handler(self, control_name: str, param) -> Callable:
        def handler(_, __, msg):
            try:
                value = msg.payload.decode("utf-8").strip()
            except Exception:
                logger.exception("Failed to decode payload for control %s", control_name)
                return
            logger.info(
                "[WB-MQTT] <<< device=%s  control=%s  value=%s  param_id=%s  topic=%s",
                self._id, control_name, value, param.value if param else None, msg.topic,
            )
            if self._loop and not self._loop.is_closed():
                fut = asyncio.run_coroutine_threadsafe(
                    self._handle_wb_command(control_name, param, value), self._loop
                )
                fut.add_done_callback(self._on_command_done)
            else:
                logger.warning("Event loop closed, ignoring command for %s", control_name)

        return handler

    async def _handle_wb_command(self, control_name: str, param, value: str) -> None:
        if param is None:
            logger.debug("[WB-MQTT] Ignoring command for read-only control %s", control_name)
            return
        control_cfg = self._controls_config.get(control_name, {})
        send_value = value
        if control_cfg.get("invert"):
            send_value = '0' if value == '1' else '1'
        param_id = param.value
        logger.debug(
            "[WB-MQTT] CMD device=%s  control=%s  param_id=%s  value=%s  send_value=%s  invert=%s",
            self._id, control_name, param_id, value, send_value, control_cfg.get("invert", False),
        )
        if param_id in self._cmd_pending:
            logger.debug(
                "[WB-MQTT] DEDUP device=%s  param_id=%s  value updated %s → %s",
                self._id, param_id, self._cmd_pending[param_id], send_value,
            )
        self._cmd_pending[param_id] = send_value
        self._cmd_event.set()

        self._pending_params[param_id] = (send_value, time.monotonic() + 30.0)
        self._update_control(control_name, value)

    @staticmethod
    def _on_command_done(fut) -> None:
        try:
            fut.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Error executing WB command")

    async def _http_get(self, params: dict) -> Optional[dict]:
        logger.debug("HTTP GET %s params=%s", self._url, params)
        try:
            async with self._session().get(
                self._url, params=params, timeout=aiohttp.ClientTimeout(total=config.HTTP_REQUEST_TIMEOUT)
            ) as resp:
                resp.raise_for_status()
                data = await resp.json(content_type=None)
                logger.debug("HTTP GET %s response: %s", self._url, data)
                return data
        except Exception as e:
            logger.warning("HTTP GET failed for %s (params=%s): %s", self._id, params, e)
            return None

    async def _http_post(self, data: dict, _is_set: bool = False) -> Optional[dict]:
        log_level = logging.INFO if _is_set else logging.DEBUG
        logger.log(log_level, "[HTTP] >>> POST %s  body=%s", self._url, data)
        try:
            async with self._session().post(
                self._url, json=data, timeout=aiohttp.ClientTimeout(total=config.HTTP_REQUEST_TIMEOUT)
            ) as resp:
                body = await resp.text()
                try:
                    result = await resp.json(content_type=None)
                except Exception:
                    result = body
                if resp.status >= 400:
                    logger.warning(
                        "[HTTP] <<< %s %s  body=%s  request=%s",
                        resp.status, self._url, body, data,
                    )
                    return None
                logger.log(log_level, "[HTTP] <<< %s %s  response=%s", resp.status, self._url, result)
                return result
        except aiohttp.ClientResponseError as e:
            logger.warning("[HTTP] %s %s — HTTP error %s %s", self._id, data, e.status, e.message)
            return None
        except Exception as e:
            logger.warning("[HTTP] %s %s — %s: %s", self._id, data, type(e).__name__, e)
            return None

    async def get_telemetry(self) -> Optional[dict]:
        logger.debug("[HTTP] Requesting telemetry for %s (cmd=%s)", self._id, config.CmdCode.TELEMETRY.value)
        return await self._http_post({"cmd": config.CmdCode.TELEMETRY.value})

    async def get_params(self) -> Optional[dict]:
        logger.debug("[HTTP] Requesting params for %s (cmd=%s)", self._id, config.CmdCode.PARAMS.value)
        return await self._http_post({"cmd": config.CmdCode.PARAMS.value})

    async def _verify_param_set(self, param_id: int, sent_value: str) -> None:
        await asyncio.sleep(2)
        data = await self.get_params()
        if not data:
            logger.warning("[HTTP] VERIFY: could not re-read params for %s after setting param_id=%s", self._id, param_id)
            return
        flat = self._normalize_params(data)
        actual = flat.get(str(param_id))
        if actual is None:
            logger.warning("[HTTP] VERIFY: param_id=%s not in re-read response for %s", param_id, self._id)
            return
        sent_bool = sent_value in ('1', 'true', 'True')
        actual_bool = self._to_bool(actual)
        if str(actual) == sent_value or actual_bool == sent_bool:
            logger.info("[HTTP] VERIFY OK device=%s  param_id=%s  sent=%s  actual=%s", self._id, param_id, sent_value, actual)
        else:
            logger.warning(
                "[HTTP] VERIFY MISMATCH device=%s  param_id=%s  sent=%s  actual=%s",
                self._id, param_id, sent_value, actual,
            )

    def _d2w_native_value(self, param_id: int, value_str: str):
        for cfg in self._controls_config.values():
            if cfg.get("param") and cfg["param"].value == param_id:
                ctype = cfg["meta"].get("control_type", "text")
                if ctype == "switch":
                    return value_str == "1"
                try:
                    return int(value_str)
                except ValueError:
                    return float(value_str)
        return value_str

    async def set_param(self, param_id: int, value_str: str) -> None:
        if self._mqtt_enable and self._model == "ms" and param_id == config.ParamCodeMS.RELAY_STATE.value:
            topic = self._mqtt_pub_base_topic + "load"
            logger.debug("[MQTT] >>> device=%s  topic=%s  value=%s", self._id, topic, value_str)
            self._mqtt.publish(topic, value_str)
            return

        if self._model == "ms":
            type_code = self._ms_type_codes.get(param_id, 2)
            payload = {"sn": self._sn, "par": [[param_id, type_code, value_str]]}
        else:
            native = self._d2w_native_value(param_id, value_str)
            payload = {"sn": self._sn, "par": {str(param_id): native, "ts": int(time.time())}}

        logger.debug(
            "[HTTP] SET device=%s  param_id=%s  value=%s  payload=%s",
            self._id, param_id, value_str, payload,
        )
        result = await self._http_post(payload, _is_set=True)
        if result is None:
            logger.warning("[HTTP] SET FAILED device=%s  param_id=%s  value=%s", self._id, param_id, value_str)
        else:
            logger.debug("[HTTP] SET OK device=%s  param_id=%s  value=%s  result=%s", self._id, param_id, value_str, result)
            asyncio.create_task(self._verify_param_set(param_id, value_str))

    @staticmethod
    def _to_bool(val) -> bool:
        if isinstance(val, bool):
            return val
        return str(val).strip() in ('1', 'true', 'True')

    @staticmethod
    def _fmt(val) -> str:
        if isinstance(val, bool):
            return '1' if val else '0'
        return str(val)

    def _normalize_telemetry(self, data: dict) -> dict:
        if self._model == "ms":
            return data
        raw = data.get("telemetry", {})
        flat = {}
        for prefix, sub in raw.items():
            if isinstance(sub, dict):
                for idx, val in sub.items():
                    flat[f"{prefix}.{idx}"] = val
        logger.debug("D2W telemetry normalized: %s", flat)
        return flat

    def _normalize_params(self, data: dict) -> dict:
        par = data.get("par", {})
        if isinstance(par, list):
            for item in par:
                if len(item) >= 3:
                    self._ms_type_codes[int(item[0])] = int(item[1])
            result = {str(item[0]): item[2] for item in par if len(item) >= 3}
        elif isinstance(par, dict):
            result = {str(k): v for k, v in par.items() if k != 'ts'}
        else:
            result = {}
        logger.debug("Params normalized for %s: %s", self._id, result)
        return result

    def _apply_telemetry(self, data: dict) -> None:
        if not data:
            return
        flat = self._normalize_telemetry(data)
        logger.debug("Applying telemetry for %s: %s", self._id, flat)

        temp_raw = flat.get("t.0")
        if temp_raw is not None:
            temp = round(int(temp_raw) / 16, 1)
            logger.debug("Temperature for %s: %.1f°C (raw=%s)", self._id, temp, temp_raw)
            self._update_control("Temperature", str(temp))

        esp_temp_raw = flat.get("t.7")
        if esp_temp_raw is not None and "ESP temperature" in self._controls_config:
            esp_temp = round(int(esp_temp_raw) / 16, 1)
            logger.debug("ESP temperature for %s: %.1f°C (raw=%s)", self._id, esp_temp, esp_temp_raw)
            self._update_control("ESP temperature", str(esp_temp))

        load_raw = flat.get("f.10")
        if load_raw is not None:
            load_on = self._to_bool(load_raw)
            if self._controls_config.get("Load", {}).get("invert_telemetry"):
                load_on = not load_on
            logger.debug("Load flag for %s: %s → %s (invert_telemetry=%s)", self._id, load_raw, load_on,
                         self._controls_config.get("Load", {}).get("invert_telemetry", False))
            self._update_control("Load", "Включено" if load_on else "Выключено")

        if self._model == "ms":
            self._apply_telemetry_ms(flat)
        elif self._model == "d2w":
            self._apply_telemetry_d2w(flat)

    def _apply_telemetry_ms(self, flat: dict) -> None:
        relay_raw = flat.get("f.10")
        if relay_raw is not None:
            relay_on = self._to_bool(relay_raw)
            if self._controls_config.get("Relay", {}).get("invert_telemetry"):
                relay_on = not relay_on
            logger.debug("MS relay state for %s: %s → %s (invert_telemetry=%s)",
                         self._id, relay_raw, relay_on,
                         self._controls_config.get("Relay", {}).get("invert_telemetry", False))
            self._update_control("Relay", "1" if relay_on else "0")

    def _apply_telemetry_d2w(self, flat: dict) -> None:
        voltage = flat.get("u.15")
        if voltage is not None:
            logger.debug("D2W voltage for %s: %s V", self._id, voltage)
            self._update_control("Voltage", str(voltage))

        power_raw = flat.get("m.1")
        if power_raw is not None:
            power_on = int(power_raw) != 1
            logger.debug("D2W power state for %s: m.1=%s → Power=%s", self._id, power_raw, "1" if power_on else "0")
            self._update_control("Power", "1" if power_on else "0")

    def _apply_params(self, data: dict) -> None:
        if self._wb_device:
            for control_name, control_cfg in self._controls_config.items():
                const_value = control_cfg.get("const_value")
                if const_value is not None:
                    self._wb_device.set_control_value(control_name, const_value, force=True)

        if not data:
            return
        flat = self._normalize_params(data)
        logger.debug("Applying params for %s: %s", self._id, flat)
        param_map = {
            cfg["param"].value: name
            for name, cfg in self._controls_config.items()
            if "param" in cfg
        }
        updated = 0
        for param_id, control_name in param_map.items():
            if self._model == "ms" and param_id == config.ParamCodeMS.RELAY_STATE.value:
                continue
            raw = flat.get(str(param_id))
            if raw is not None:
                pending = self._pending_params.get(param_id)
                if pending is not None:
                    sent_val, expire_time = pending
                    if time.monotonic() > expire_time:
                        del self._pending_params[param_id]
                    elif raw == sent_val or self._to_bool(raw) == (sent_val in ('1', 'true', 'True')):
                        logger.info("[PENDING] CONFIRMED device=%s param_id=%s sent=%s actual=%s",
                                    self._id, param_id, sent_val, raw)
                        del self._pending_params[param_id]
                    else:
                        logger.debug("[PENDING] WAIT device=%s param_id=%s sent=%s actual=%s",
                                     self._id, param_id, sent_val, raw)
                        continue

                control_cfg = self._controls_config[control_name]
                if control_cfg.get("invert"):
                    value = '0' if self._to_bool(raw) else '1'
                elif control_cfg["meta"].get("control_type") == "text":
                    value = "Включено" if self._to_bool(raw) else "Выключено"
                else:
                    value = self._fmt(raw)
                self._update_control(control_name, value)
                logger.debug("Param id=%s → control '%s' = %s (raw=%s, invert=%s)",
                             param_id, control_name, value, raw, control_cfg.get("invert", False))
                updated += 1

        logger.debug("Params applied for %s: %d/%d controls updated", self._id, updated, len(param_map))

    def _on_inner_mqtt_connect(self, client, userdata, flags, rc):
        if rc != 0:
            logger.warning("Inner MQTT connect failed rc=%s for %s", rc, self._id)
            return
        logger.info("Inner MQTT connected for %s", self._id)
        for topic in [self._mqtt_sub_base_topic + "#"]:
            client.subscribe(topic)
            self._subscribed_topics.add(topic)

    def _on_inner_mqtt_message(self, client, userdata, msg):
        topic_suffix = msg.topic.replace(self._mqtt_sub_base_topic, "")
        try:
            value = msg.payload.decode("utf-8").strip()
        except Exception:
            logger.warning("[inner-MQTT] Failed to decode payload on %s for %s", msg.topic, self._id)
            return
        logger.debug(
            "[inner-MQTT] <<< device=%s  topic=%s  suffix=%s  value=%s",
            self._id, msg.topic, topic_suffix, value,
        )
        if topic_suffix == "load":
            load_on = value == "1"
            if self._controls_config.get("Load", {}).get("invert_telemetry"):
                load_on = not load_on
            load_str = "Включено" if load_on else "Выключено"
            logger.debug("[inner-MQTT] Updating Load=%s (raw=%s, invert_telemetry=%s) for %s",
                         load_str, value, self._controls_config.get("Load", {}).get("invert_telemetry", False), self._id)
            self._update_control("Load", load_str)
            if self._model == "ms":
                relay_val = value
                if self._controls_config.get("Relay", {}).get("invert_telemetry"):
                    relay_val = "0" if value == "1" else "1"
                logger.debug("[inner-MQTT] Updating Relay=%s (raw=%s, invert_telemetry=%s) for %s",
                             relay_val, value,
                             self._controls_config.get("Relay", {}).get("invert_telemetry", False),
                             self._id)
                self._update_control("Relay", relay_val)

    def _unsubscribe_all(self) -> None:
        for topic in self._subscribed_topics:
            self._mqtt.unsubscribe(topic)
        self._subscribed_topics.clear()

    async def run(self) -> None:
        logger.info("Starting RelayDevice %s (%s) model=%s ip=%s", self._id, self._title, self._model, self._ip)
        self._loop = asyncio.get_running_loop()
        self._create_wb_controls()

        if self._mqtt_enable:
            logger.info("Inner MQTT enabled for %s, connecting...", self._id)
            self._mqtt.on_connect = self._on_inner_mqtt_connect
            self._mqtt.on_message = self._on_inner_mqtt_message
            self._mqtt.start()

        try:
            logger.info("Initial poll for %s from %s", self._id, self._url)
            params, telemetry = await asyncio.gather(self.get_params(), self.get_telemetry())

            if params:
                self._apply_params(params)
                logger.info("Initial params loaded for %s", self._id)
            else:
                logger.warning("Failed to load initial params for %s", self._id)

            if telemetry:
                self._apply_telemetry(telemetry)
                logger.info("Initial telemetry loaded for %s", self._id)
            else:
                logger.warning("Failed to load initial telemetry for %s", self._id)

            self._set_error_state(not params and not telemetry)

            await asyncio.gather(
                asyncio.create_task(self._telemetry_loop()),
                asyncio.create_task(self._params_loop()),
                asyncio.create_task(self._command_loop()),
            )
        except asyncio.CancelledError:
            logger.info("RelayDevice %s run cancelled", self._id)
        finally:
            logger.info("RelayDevice %s shutting down", self._id)
            self._unsubscribe_all()
            if self._mqtt_enable:
                self._mqtt.stop()
            await self.close_session()
            logger.info("RelayDevice %s stopped", self._id)

    async def _telemetry_loop(self) -> None:
        logger.info("Telemetry loop started for %s (interval=%ss)", self._id, TELEMETRY_POLL_INTERVAL)
        while True:
            logger.debug("Polling telemetry for %s", self._id)
            data = await self.get_telemetry()
            if data:
                self._apply_telemetry(data)
                if self._telemetry_failures > 0:
                    logger.info("Telemetry restored for %s after %d failure(s)", self._id, self._telemetry_failures)
                self._telemetry_failures = 0
                self._set_error_state(False)
            else:
                self._telemetry_failures += 1
                logger.warning(
                    "Telemetry poll failed for %s (%d/%d consecutive failures)",
                    self._id, self._telemetry_failures, config.HTTP_FAILURE_THRESHOLD,
                )
                if self._telemetry_failures >= config.HTTP_FAILURE_THRESHOLD:
                    logger.error(
                        "Telemetry failure threshold reached for %s (%d), setting error state",
                        self._id, self._telemetry_failures,
                    )
                    self._set_error_state(True)
            await asyncio.sleep(TELEMETRY_POLL_INTERVAL)

    async def _params_loop(self) -> None:
        logger.info("Params loop started for %s (interval=%ss)", self._id, PARAMS_POLL_INTERVAL)
        while True:
            try:
                await asyncio.wait_for(self._poll_event.wait(), timeout=PARAMS_POLL_INTERVAL)
                self._poll_event.clear()
                logger.debug("Params poll triggered by command for %s", self._id)
            except asyncio.TimeoutError:
                pass
            logger.debug("Polling params for %s", self._id)
            data = await self.get_params()
            if not data:
                logger.warning("Params poll failed for %s", self._id)
            self._apply_params(data or {})

    async def _command_loop(self) -> None:
        logger.info("Command loop started for %s", self._id)
        while True:
            await self._cmd_event.wait()
            self._cmd_event.clear()
            await asyncio.sleep(CMD_DEBOUNCE_DELAY)
            batch, self._cmd_pending = self._cmd_pending, {}
            logger.info("[CMD-QUEUE] Sending batch of %d command(s) for %s: %s", len(batch), self._id, list(batch.keys()))
            for param_id, value in batch.items():
                logger.info("[CMD-QUEUE] SEND device=%s  param_id=%s  value=%s", self._id, param_id, value)
                try:
                    await self.set_param(param_id, value)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("[CMD-QUEUE] Error sending command device=%s  param_id=%s", self._id, param_id)
            self._poll_event.set()


class RelayClient:
    def __init__(self, devices_config) -> None:
        self.devices_config = devices_config
        self.mqtt_server_uri = devices_config.mqtt_server_uri
        self.mqtt_client_running = False
        self.active_devices: Dict[str, dict] = {}
        self.initializing: Set[str] = set()
        self.monitor_task: Optional[asyncio.Task] = None
        self.mqtt_client: Optional[MQTTClient] = None

    def _on_mqtt_client_connect(self, _, __, ___, rc):
        if rc == 0:
            self.mqtt_client_running = True
            logger.info("WB MQTT client connected")

    def _on_mqtt_client_disconnect(self, _, userdata, rc):
        self.mqtt_client_running = False
        if rc == 0:
            logger.info("WB MQTT client disconnected normally")
            return
        logger.warning("WB MQTT client disconnected with error rc=%s", rc)
        if userdata is not None:
            try:
                asyncio.run_coroutine_threadsafe(self._exit_gracefully(), userdata)
            except Exception:
                logger.exception("Error scheduling exit on disconnect")

    def _on_term_signal(self) -> None:
        asyncio.create_task(self._exit_gracefully())
        logger.info("Signal received, exiting")

    async def _exit_gracefully(self) -> None:
        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _wait_for_mqtt_connect(self) -> None:
        while not self.mqtt_client_running:
            await asyncio.sleep(0.1)

    async def init_device(self, device_config: DeviceConfig) -> None:
        device_id = device_config.device_id
        if not device_id or device_id in self.initializing:
            return
        self.initializing.add(device_id)
        logger.info(
            "Initializing device %s (%s) model=%s ip=%s",
            device_id, device_config.device_title, device_config.device_model, device_config.device_ip,
        )
        try:
            await self.remove_device(device_id)

            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None,
                wbmqtt.remove_topics_by_device_prefix,
                self.mqtt_client,
                device_id,
            )

            relay_device = RelayDevice(device_config, self.mqtt_server_uri, self.mqtt_client)
            task = asyncio.create_task(relay_device.run())
            self.active_devices[device_id] = {"task": task, "relay": relay_device}

            def done_callback(t):
                exc = t.exception() if not t.cancelled() else None
                if exc:
                    logger.error("Device task %s finished with exception: %s", device_id, exc)
                else:
                    logger.info("Device task %s finished", device_id)
                asyncio.create_task(self.remove_device(device_id))

            task.add_done_callback(done_callback)
            logger.info("Device %s started successfully", device_id)
        except Exception:
            logger.exception("Failed to initialize device %s", device_id)
        finally:
            self.initializing.discard(device_id)

    async def remove_device(self, device_id: str) -> None:
        entry = self.active_devices.pop(device_id, None)
        if entry:
            logger.info("Removing device %s", device_id)
            try:
                entry["relay"]._remove_wb_controls()
                await entry["relay"].close_session()
                entry["task"].cancel()
                logger.debug("Device %s removed successfully", device_id)
            except Exception:
                logger.exception("Error removing device %s", device_id)

    async def _monitor_devices(self) -> None:
        logger.info("Device monitor started, watching %d configured device(s)", len(self.devices_config.devices))
        while True:
            try:
                configured_ids = {d.device_id for d in self.devices_config.devices}

                for device_config in self.devices_config.devices:
                    device_id = device_config.device_id
                    if device_id and (
                        device_id not in self.active_devices
                        or self.active_devices[device_id]["task"].done()
                    ):
                        logger.info("Monitor: device %s not running, restarting...", device_id)
                        asyncio.create_task(self.init_device(device_config))

                for dev_id in list(self.active_devices.keys()):
                    if dev_id not in configured_ids:
                        logger.info("Monitor: device %s no longer configured, removing", dev_id)
                        await self.remove_device(dev_id)

                logger.debug(
                    "Monitor: %d active device(s): %s",
                    len(self.active_devices), list(self.active_devices.keys()),
                )
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in monitor_devices loop")

    async def run(self) -> None:
        logger.info(
            "RelayClient starting: %d device(s), broker=%s",
            len(self.devices_config.devices), self.mqtt_server_uri,
        )
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, self._on_term_signal)
        loop.add_signal_handler(signal.SIGINT, self._on_term_signal)

        self.mqtt_client = MQTTClient("welrok-relay", self.mqtt_server_uri)
        self.mqtt_client.user_data_set(loop)
        self.mqtt_client.on_connect = self._on_mqtt_client_connect
        self.mqtt_client.on_disconnect = self._on_mqtt_client_disconnect
        self.mqtt_client.start()

        logger.info("Waiting for WB MQTT connection to %s...", self.mqtt_server_uri)
        try:
            await asyncio.wait_for(self._wait_for_mqtt_connect(), timeout=5.0)
            logger.info("WB MQTT connected")
        except asyncio.TimeoutError:
            logger.warning("WB MQTT client did not connect within timeout, proceeding anyway")

        self.monitor_task = asyncio.create_task(self._monitor_devices())

        try:
            await self.monitor_task
        except asyncio.CancelledError:
            logger.info("RelayClient run cancelled")
        finally:
            logger.info("RelayClient shutting down...")
            if self.monitor_task:
                self.monitor_task.cancel()
            for dev_id in list(self.active_devices.keys()):
                await self.remove_device(dev_id)
            self.mqtt_client.stop()
            logger.info("WB MQTT client stopped")

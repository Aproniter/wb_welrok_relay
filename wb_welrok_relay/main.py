import argparse
import asyncio
import json
import logging
import sys
from dataclasses import dataclass, field
from typing import List, Optional

import jsonschema

from wb_welrok_relay import config
from wb_welrok_relay.config import DeviceConfig
from wb_welrok_relay.device import RelayClient

logger = logging.getLogger(__name__)


@dataclass
class AppConfig:
    devices: List[DeviceConfig] = field(default_factory=list)
    mqtt_server_uri: str = ""
    debug: bool = False


def setup_logging(debug: bool = False) -> None:
    level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(level=level, format="%(levelname)s: %(message)s (%(filename)s:%(lineno)d)")
    logger.setLevel(level)


def load_config(config_path: str, schema_path: str) -> Optional[AppConfig]:
    logger.info("Loading config from %s (schema: %s)", config_path, schema_path)
    try:
        with open(config_path, "r", encoding="utf-8") as f_config, open(
            schema_path, "r", encoding="utf-8"
        ) as f_schema:
            config_data = json.load(f_config)
            schema = json.load(f_schema)
            jsonschema.validate(config_data, schema)

            device_ids = [d["device_id"] for d in config_data.get("devices", [])]
            if len(device_ids) != len(set(device_ids)):
                raise ValueError("Device ID must be unique")

    except FileNotFoundError as e:
        logger.error("Config or schema file not found: %s", e)
        return None
    except (jsonschema.ValidationError, ValueError) as e:
        logger.error("Config validation error: %s", e)
        return None

    devices = [DeviceConfig(**d) for d in config_data.get("devices", [])]
    logger.info(
        "Config loaded: %d device(s), broker=%s, debug=%s",
        len(devices),
        config_data.get("mqtt_server_uri", config.DEFAULT_BROKER_URL),
        config_data.get("debug", False),
    )
    return AppConfig(
        devices=devices,
        mqtt_server_uri=config_data.get("mqtt_server_uri", config.DEFAULT_BROKER_URL),
        debug=config_data.get("debug", False),
    )


def main(argv: Optional[list] = None) -> int:
    if argv is None:
        argv = sys.argv

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-j", action="store_true", help=f"Make JSON for wb-mqtt-confed from {config.CONFIG_FILEPATH}"
    )
    parser.add_argument("-c", "--config", type=str, default=config.CONFIG_FILEPATH, help="Config file")
    args = parser.parse_args(argv[1:])

    if args.j:
        with open(args.config, "r", encoding="utf-8") as f:
            json.dump(json.load(f), sys.stdout, sort_keys=True, indent=2)
        return 0

    cfg = load_config(args.config, config.SCHEMA_FILEPATH)
    if cfg is None:
        logger.error("Invalid configuration, exiting")
        return 6

    setup_logging(cfg.debug)
    logger.info("Welrok relay service starting")

    relay_client = RelayClient(cfg)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        loop.run_until_complete(relay_client.run())
    except asyncio.CancelledError:
        logger.info("Shutdown complete")
    finally:
        loop.close()
        logger.info("Welrok relay service stopped")

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

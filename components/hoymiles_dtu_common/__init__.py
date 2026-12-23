"""Shared DTUP, fixed cache, CRC and RS485 code for the gateway and proxy."""

from pathlib import Path
import re

import esphome.config_validation as cv
import esphome.final_validate as fv
from esphome.components import esp32

CONF_LEGACY = "legacy_4mb_layout"
CONFIG_SCHEMA = cv.Schema({cv.Optional(CONF_LEGACY, default=False): cv.boolean})


def _validate_layout(config):
    if config[CONF_LEGACY]:
        board = fv.full_config.get()["esp32"]
        if board["flash_size"] != "4MB" or board["variant"] != "ESP32C3":
            raise cv.Invalid("The legacy layout requires an ESP32-C3 with 4 MB flash")
        if "partitions" in board:
            raise cv.Invalid("Remove esp32.partitions when selecting the legacy layout")
        framework = board["framework"]
        if framework["type"] != "esp-idf" or framework["advanced"]["enable_ota_rollback"]:
            raise cv.Invalid("The legacy bootloader requires ESP-IDF with enable_ota_rollback: false")
    return config


FINAL_VALIDATE_SCHEMA = _validate_layout


async def to_code(config):
    if config[CONF_LEGACY]:
        # Preserve factory, NVS and both OTA offsets on previously migrated boards.
        csv_path = Path(__file__).with_name("legacy-4mb.csv")
        if not esp32.add_extra_build_file("partitions.csv", csv_path):
            raise cv.Invalid("A different partition table was already registered")



def gateway_id(value):
    value = cv.string_strict(value)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,15}", value):
        raise cv.Invalid("gateway_id must be 1-15 ASCII letters, digits, underscores or hyphens")
    return value

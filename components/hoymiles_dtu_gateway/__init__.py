"""ESPHome gateway for a local DTU on a dedicated C3 RS485 UART."""

import esphome.codegen as cg
import esphome.config_validation as cv
from esphome import pins
from esphome.components import binary_sensor, esp32, sensor, socket, text_sensor
from esphome.components.hoymiles_dtu_common import gateway_id
from esphome.const import CONF_ID, CONF_RX_PIN, CONF_TX_PIN

DEPENDENCIES = ["esp32", "wifi"]
CONFLICTS_WITH = ["hoymiles_dtu_proxy"]
AUTO_LOAD = ["hoymiles_dtu_common", "sensor", "binary_sensor", "text_sensor", "socket"]

ns = cg.esphome_ns.namespace("hoymiles_dtu_gateway")
DtuGateway = ns.class_("DtuGateway", cg.PollingComponent)
NUMBERS = ("cache_generation", "cache_entries", "fresh_entries", "proxy_sessions")

def validate(config):
    if config[CONF_TX_PIN] == config[CONF_RX_PIN]:
        raise cv.Invalid("RS485 TX and RX need separate pins")
    seconds = config["dtu_probe_interval"].total_seconds
    if seconds != 0 and not 10 <= seconds <= 0xFFFFFFFF:
        raise cv.Invalid("dtu_probe_interval must be 0s (disabled) or at least 10s and fit in 32 bits")
    retry = config["dtu_absent_probe_interval"].total_seconds
    if not 1 <= retry <= 0xFFFFFFFF:
        raise cv.Invalid("dtu_absent_probe_interval must be at least 1s and fit in 32 bits")
    return config

CONFIG_SCHEMA = cv.All(
    cv.Schema({
        cv.GenerateID(): cv.declare_id(DtuGateway),
        cv.Required("gateway_id"): gateway_id,
        cv.Required("proxy_host"): cv.ipv4address,
        cv.Optional("proxy_port", default=8812): cv.port,
        cv.Required(CONF_TX_PIN): pins.internal_gpio_output_pin_number,
        cv.Required(CONF_RX_PIN): pins.internal_gpio_input_pin_number,
        cv.Optional("proxy_connected"): binary_sensor.binary_sensor_schema(),
        cv.Optional("dtu_probe_interval", default="60s"): cv.positive_time_period_seconds,
        cv.Optional("dtu_absent_probe_interval", default="5s"): cv.positive_time_period_seconds,
        cv.Optional("dtu_present"): binary_sensor.binary_sensor_schema(
            device_class="connectivity", entity_category="diagnostic",
        ),
        cv.Optional("proxy_receive_age"): sensor.sensor_schema(
            unit_of_measurement="s", device_class="duration",
            accuracy_decimals=1, entity_category="diagnostic",
        ),
        cv.Optional("role"): text_sensor.text_sensor_schema(),
        **{cv.Optional(key): sensor.sensor_schema(accuracy_decimals=0) for key in NUMBERS},
    }).extend(cv.polling_component_schema("5s")),
    validate,
    socket.consume_sockets(1, "dtup"),
)

async def to_code(config):
    esp32.include_builtin_idf_component("esp_driver_uart")
    var = cg.new_Pvariable(
        config[CONF_ID], config["gateway_id"], str(config["proxy_host"]), config["proxy_port"],
        config[CONF_TX_PIN], config[CONF_RX_PIN], config["dtu_probe_interval"].total_seconds,
        config["dtu_absent_probe_interval"].total_seconds,
    )
    await cg.register_component(var, config)
    for key in (*NUMBERS, "proxy_receive_age"):
        if key in config:
            entity = await sensor.new_sensor(config[key])
            cg.add(getattr(var, f"set_{key}_sensor")(entity))
    for key in ("proxy_connected", "dtu_present"):
        if key in config:
            entity = await binary_sensor.new_binary_sensor(config[key])
            cg.add(getattr(var, f"set_{key}_binary_sensor")(entity))
    if "role" in config:
        role = await text_sensor.new_text_sensor(config["role"])
        cg.add(var.set_role_text_sensor(role))

"""ESPHome binding for a single C3 DTU proxy with a dedicated RS485 UART."""
import esphome.codegen as cg
import esphome.config_validation as cv
from esphome import pins
from esphome.components import binary_sensor, esp32, sensor, socket, text_sensor
from esphome.components.hoymiles_dtu_common import gateway_id
from esphome.const import CONF_ID, CONF_RX_PIN, CONF_TX_PIN

MAX_CLIENTS = 5
DEPENDENCIES = ["esp32", "wifi"]
AUTO_LOAD = ["hoymiles_dtu_common", "sensor", "binary_sensor", "text_sensor", "socket"]

ns = cg.esphome_ns.namespace("hoymiles_dtu_proxy")
DtuProxy = ns.class_("DtuProxy", cg.PollingComponent)

DIAGNOSTICS = (
    "connected_gateways",
    "missing_gateways",
    "unexpected_gateways",
    "healthy_gateways",
    "synchronized_gateways",
    "cache_generation",
    "cache_entries",
)
FLAGS = (
    "fleet_healthy",
    "network_transition",
    "network_connected",
    "master_confirmed",
    "meter_available",
    "power_available",
    "energy_available",
)
MEASUREMENTS = {
    ("power", "W", 0): (
        "phase_total_power",
        "phase_a_power",
        "phase_b_power",
        "phase_c_power",
    ),
    ("voltage", "V", 2): (
        "voltage_phase_a",
        "voltage_phase_b",
        "voltage_phase_c",
    ),
    ("current", "A", 3): (
        "current_phase_a",
        "current_phase_b",
        "current_phase_c",
    ),
    ("power_factor", "%", 1): (
        "power_factor_total",
        "power_factor_phase_a",
        "power_factor_phase_b",
        "power_factor_phase_c",
    ),
    ("energy", "Wh", 0): (
        "total_imported_wh",
        "total_exported_wh",
        "phase_a_imported_wh",
        "phase_a_exported_wh",
        "phase_b_imported_wh",
        "phase_b_exported_wh",
        "phase_c_imported_wh",
        "phase_c_exported_wh",
    ),
}
NUMBERS = {name: sensor.sensor_schema(accuracy_decimals=0) for name in DIAGNOSTICS}
for (kind, unit, precision), names in MEASUREMENTS.items():
    for name in names:
        NUMBERS[name] = sensor.sensor_schema(
            unit_of_measurement=unit,
            device_class=kind,
            accuracy_decimals=precision,
            state_class="total_increasing" if kind == "energy" else "measurement",
        )

# In the same order as DtuProxy::add_gateway. These entities belong to the
# proxy so HA can still see a broken gateway's connection flag.
MEMBER_FLAGS = {
    "connected": "Connected",
    "healthy": "Healthy",
    "cache_synchronized": "Cache Synchronized",
    "resynchronizing": "Resynchronizing",
}
MEMBER_NUMBERS = {
    "cache_ack_age": "Cache Acknowledgment Age",
    "prepare_timeouts": "Prepare Timeouts",
    "commit_timeouts": "Commit Timeouts",
    "master_attempts": "Master Attempts",
}

def member_schema(value):
    # Allow a short ID or an expanded mapping with normal ESPHome entity options.
    if not isinstance(value, dict):
        value = {"gateway_id": value}
    name = gateway_id(value.get("gateway_id"))
    fields = {cv.Required("gateway_id"): gateway_id}
    for key, label in MEMBER_FLAGS.items():
        default = {"name": f"{name} {label}", "disabled_by_default": key == "resynchronizing"}
        fields[cv.Optional(key, default=default)] = binary_sensor.binary_sensor_schema(
            entity_category="diagnostic",
            device_class="running" if key == "resynchronizing" else "connectivity",
        )
    for key, label in MEMBER_NUMBERS.items():
        default = {"name": f"{name} {label}", "disabled_by_default": True}
        age = key == "cache_ack_age"
        fields[cv.Optional(key, default=default)] = sensor.sensor_schema(
            entity_category="diagnostic", accuracy_decimals=1 if age else 0,
            **({"unit_of_measurement": "s", "device_class": "duration"} if age else {}),
        )
    return cv.Schema(fields)(value)

def validate(config):
    if config[CONF_TX_PIN] == config[CONF_RX_PIN]:
        raise cv.Invalid("RS485 TX and RX need separate pins")
    members = config.get("expected_gateways", [])
    keys = {item["gateway_id"].lower().replace("-", "_") for item in members}
    if len(keys) != len(members):
        raise cv.Invalid("expected_gateways must use unique IDs and distinct HA names")
    if not members and ("missing_gateways" in config or "unexpected_gateways" in config):
        raise cv.Invalid("membership counts require expected_gateways")
    return config

CONFIG_SCHEMA = cv.All(
    cv.Schema({
        cv.GenerateID(): cv.declare_id(DtuProxy),
        cv.Optional("expected_gateways"): cv.All([member_schema], cv.Length(min=1, max=MAX_CLIENTS)),
        cv.Optional("meter_address", default=30): cv.int_range(min=1, max=247),
        cv.Required(CONF_TX_PIN): pins.internal_gpio_output_pin_number,
        cv.Required(CONF_RX_PIN): pins.internal_gpio_input_pin_number,
        cv.Optional("active_master"): text_sensor.text_sensor_schema(),
        **{cv.Optional(key): schema for key, schema in NUMBERS.items()},
        **{cv.Optional(key): binary_sensor.binary_sensor_schema() for key in FLAGS},
    }).extend(cv.polling_component_schema("5s")),
    validate,
    socket.consume_sockets(MAX_CLIENTS + 1, "dtup"),
    socket.consume_sockets(1, "dtup", socket.SocketType.TCP_LISTEN),
)

async def to_code(config):
    esp32.include_builtin_idf_component("esp_driver_uart")
    var = cg.new_Pvariable(
        config[CONF_ID], config["meter_address"], config[CONF_TX_PIN], config[CONF_RX_PIN]
    )
    await cg.register_component(var, config)
    for member in config.get("expected_gateways", []):
        flags = [await binary_sensor.new_binary_sensor(member[key]) for key in MEMBER_FLAGS]
        numbers = [await sensor.new_sensor(member[key]) for key in MEMBER_NUMBERS]
        cg.add(var.add_gateway(member["gateway_id"], *flags, *numbers))
    for key in NUMBERS:
        if key in config:
            entity = await sensor.new_sensor(config[key])
            cg.add(getattr(var, f"set_{key}_sensor")(entity))
    for key in FLAGS:
        if key in config:
            flag = await binary_sensor.new_binary_sensor(config[key])
            cg.add(getattr(var, f"set_{key}_binary_sensor")(flag))
    if "active_master" in config:
        cg.add(var.set_active_master_text_sensor(
            await text_sensor.new_text_sensor(config["active_master"])
        ))

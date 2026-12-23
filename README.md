# Hoymiles DTU proxy for ESPHome

An ESP32-C3 proxy polls a CHINT DTSU666 meter over RS485. Up to five
ESP32-C3 gateways connect to individual Hoymiles DTUs. The components handle
the DTU-specific serial frames, the meter cache, synchronization and master
election. ESPHome handles Wi-Fi, the Home Assistant API and firmware updates.

Tested build target: ESPHome 2026.12.2, ESP-IDF, ESP32-C3 with 4 MB flash.

## Use in a private ESPHome configuration

Add one role to a node with ESP32, ESP-IDF and Wi-Fi configured. Set the pins
to match the transceiver. The serial bus uses UART1 at 9600 8N1. Keep TCP
8812 on a trusted network. DTUP traffic is independent of ESPHome API encryption.

For a gateway, add the following. Store the proxy's IPv4 address in the
adjacent private `secrets.yaml` file. Assign each gateway a distinct ID.

```yaml
external_components:
  - source:
      type: git
      url: https://github.com/hmsta/esphome-dtu-proxy.git
      ref: v1.0.0
    refresh: never
    components: [hoymiles_dtu_common, hoymiles_dtu_gateway]

hoymiles_dtu_gateway:
  gateway_id: GW-01
  proxy_host: !secret dtu_proxy_ip
  tx_pin: GPIO6
  rx_pin: GPIO7
  dtu_present:
    name: DTU Present
  role:
    name: Gateway Role
```

For the meter node, use this configuration with the meter's actual address.

```yaml
external_components:
  - source:
      type: git
      url: https://github.com/hmsta/esphome-dtu-proxy.git
      ref: v1.0.0
    refresh: never
    components: [hoymiles_dtu_common, hoymiles_dtu_proxy]

hoymiles_dtu_proxy:
  meter_address: 30
  tx_pin: GPIO6
  rx_pin: GPIO7
  expected_gateways: [GW-01]
  active_master:
    name: Active Master
  phase_total_power:
    name: Total active power
  total_imported_wh:
    name: Imported energy
  total_exported_wh:
    name: Exported energy
```

`expected_gateways` controls diagnostics. Election uses the built-in priority
from GW-01 through GW-05 and requires DTU presence. The slave probes default
to 5 seconds while absent and 60 seconds while present. Review the Python
schemas in each component for additional diagnostics and readings.

## Existing installations

New boards use the ESPHome partition defaults. The optional
`hoymiles_dtu_common.legacy_4mb_layout` flag is exclusively for previously
migrated ESP32-C3 boards with the [matching partition table](components/hoymiles_dtu_common/legacy-4mb.csv).
Those boards require `esp32.framework.advanced.enable_ota_rollback: false`
and application-only OTA images of at most 1,310,720 bytes. The flag selects
the build layout. It cannot convert a running board's partition table.

Keep device YAML, keys, build directories and firmware images private.
Pin the source to a reviewed commit or release and change the ref deliberately
when upgrading. See [ESPHome external components](https://esphome.io/components/external_components/).

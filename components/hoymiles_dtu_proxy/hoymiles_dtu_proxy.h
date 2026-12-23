#pragma once

#include "esphome/core/component.h"
#include "esphome/components/binary_sensor/binary_sensor.h"
#include "esphome/components/sensor/sensor.h"
#include "esphome/components/text_sensor/text_sensor.h"
#include "meter_poller.hpp"

namespace esphome::hoymiles_dtu_proxy {

class DtuProxy : public PollingComponent {
 public:
  DtuProxy(uint8_t address, int tx, int rx)
      : tx_pin_(tx), rx_pin_(rx), coordinator_(address) {}
  float get_setup_priority() const override { return setup_priority::AFTER_WIFI; }
  void setup() override;
  void loop() override;
  void update() override;

  SUB_TEXT_SENSOR(active_master)
  void add_gateway(const char *id, binary_sensor::BinarySensor *connected,
                   binary_sensor::BinarySensor *healthy, binary_sensor::BinarySensor *synced,
                   binary_sensor::BinarySensor *resyncing, sensor::Sensor *ack_age,
                   sensor::Sensor *prepare, sensor::Sensor *commit, sensor::Sensor *attempts) {
    if (expected_count_ >= app_config::kMaxClients) return;
    expected_[expected_count_] = id;
    diagnostics_[expected_count_++] = {connected, healthy, synced, resyncing,
                                       ack_age, prepare, commit, attempts};
  }
  SUB_BINARY_SENSOR(network_transition)
  SUB_BINARY_SENSOR(network_connected)
  SUB_SENSOR(missing_gateways)
  SUB_SENSOR(unexpected_gateways)
  SUB_BINARY_SENSOR(fleet_healthy)
  SUB_BINARY_SENSOR(master_confirmed)
  SUB_BINARY_SENSOR(meter_available)
  SUB_BINARY_SENSOR(power_available)
  SUB_BINARY_SENSOR(energy_available)
  SUB_SENSOR(connected_gateways)
  SUB_SENSOR(healthy_gateways)
  SUB_SENSOR(synchronized_gateways)
  SUB_SENSOR(cache_generation)
  SUB_SENSOR(cache_entries)
  SUB_SENSOR(phase_total_power)
  SUB_SENSOR(phase_a_power)
  SUB_SENSOR(phase_b_power)
  SUB_SENSOR(phase_c_power)
  SUB_SENSOR(voltage_phase_a)
  SUB_SENSOR(voltage_phase_b)
  SUB_SENSOR(voltage_phase_c)
  SUB_SENSOR(current_phase_a)
  SUB_SENSOR(current_phase_b)
  SUB_SENSOR(current_phase_c)
  SUB_SENSOR(power_factor_total)
  SUB_SENSOR(power_factor_phase_a)
  SUB_SENSOR(power_factor_phase_b)
  SUB_SENSOR(power_factor_phase_c)
  SUB_SENSOR(total_imported_wh)
  SUB_SENSOR(total_exported_wh)
  SUB_SENSOR(phase_a_imported_wh)
  SUB_SENSOR(phase_a_exported_wh)
  SUB_SENSOR(phase_b_imported_wh)
  SUB_SENSOR(phase_b_exported_wh)
  SUB_SENSOR(phase_c_imported_wh)
  SUB_SENSOR(phase_c_exported_wh)

 private:
  struct GatewayDiagnostics {
    binary_sensor::BinarySensor *connected, *healthy, *synced, *resyncing;
    sensor::Sensor *ack_age, *prepare, *commit, *attempts;
  };
  size_t expected_count_{};
  const char *expected_[app_config::kMaxClients]{};
  GatewayDiagnostics diagnostics_[app_config::kMaxClients]{};
  const int tx_pin_, rx_pin_;
  ClientCoordinator coordinator_;
  MeterPoller poller_{coordinator_};
  bool online_{false};
};

}  // namespace esphome::hoymiles_dtu_proxy

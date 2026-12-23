#include "hoymiles_dtu_proxy.h"

#include <cmath>
#include "dtu_meter_data.hpp"
#include "esphome/components/network/util.h"
#include "esphome/core/log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

namespace esphome::hoymiles_dtu_proxy {
namespace {
void publish(sensor::Sensor *sensor, float value) {
  if (sensor != nullptr) sensor->publish_state(value);
}
}  // namespace

void DtuProxy::setup() {
  coordinator_.init();
  ESP_ERROR_CHECK(poller_.init(tx_pin_, rx_pin_) ? ESP_OK : ESP_FAIL);
  ESP_ERROR_CHECK(coordinator_.start_tcp_server() ? ESP_OK : ESP_ERR_NO_MEM);
  ESP_ERROR_CHECK(xTaskCreate(
      [](void *arg) { static_cast<MeterPoller *>(arg)->run(); },
      "meter_poll", 8192, &poller_, 6, nullptr) == pdPASS ? ESP_OK : ESP_ERR_NO_MEM);
  ESP_LOGI("dtup", "DTUP port %u, meter address %u",
           app_config::kClientTcpPort, coordinator_.meter_address());
}

void DtuProxy::loop() {
  // ESPHome owns the radio. Only inform the DTUP coordinator about link changes.
  const bool connected = network::is_connected();
  if (connected == online_) return;
  online_ = connected;
  if (connected)
    coordinator_.complete_network_transition();
  else
    coordinator_.begin_network_transition("network disconnected");
}

void DtuProxy::update() {
  ClientCoordinator::Snapshot s;
  if (!coordinator_.try_snapshot(s)) return;
  const auto data = dtu::summarize_meter_data(s.meter, s.meter_count, s.sampled_ms);
  if (active_master_text_sensor_) active_master_text_sensor_->publish_state(s.master);
  const auto fleet = s.assess(expected_, expected_count_);
  if (fleet_healthy_binary_sensor_) fleet_healthy_binary_sensor_->publish_state(fleet.healthy);
  if (network_connected_binary_sensor_) network_connected_binary_sensor_->publish_state(online_);
  if (network_transition_binary_sensor_)
    network_transition_binary_sensor_->publish_state(s.network_transition);
  publish(missing_gateways_sensor_, fleet.missing);
  publish(unexpected_gateways_sensor_, fleet.unexpected);
  for (size_t i = 0; i < expected_count_; ++i) {
    const auto &diag = diagnostics_[i];
    const auto *g = fleet.members[i];
    diag.connected->publish_state(g != nullptr);
    diag.healthy->publish_state(g && g->healthy);
    diag.synced->publish_state(g && g->synchronized);
    diag.resyncing->publish_state(g && g->resyncing);
    const int64_t age = g ? g->ack_age_ms(s.sampled_ms) : -1;
    publish(diag.ack_age, age < 0 ? NAN : age / 1000.0f);
    publish(diag.prepare, g ? g->prepare_timeouts : NAN);
    publish(diag.commit, g ? g->commit_timeouts : NAN);
    publish(diag.attempts, g ? g->master_attempts : NAN);
  }
  if (master_confirmed_binary_sensor_) master_confirmed_binary_sensor_->publish_state(s.confirmed);
  if (meter_available_binary_sensor_) meter_available_binary_sensor_->publish_state(data.any_available());
  if (power_available_binary_sensor_) power_available_binary_sensor_->publish_state(data.power_available);
  if (energy_available_binary_sensor_) energy_available_binary_sensor_->publish_state(data.energy_available);
  publish(connected_gateways_sensor_, s.connected);
  publish(healthy_gateways_sensor_, s.healthy_count);
  publish(synchronized_gateways_sensor_, s.synced);
  publish(cache_generation_sensor_, s.generation);
  publish(cache_entries_sensor_, s.entries);

  // Preserve separate power/energy expiry and the units exposed by ha-dtuproxy.
  publish(phase_total_power_sensor_, data.power_available ? data.power.phase_total_power : NAN);
  publish(phase_a_power_sensor_, data.power_available ? data.power.phase_a_power : NAN);
  publish(phase_b_power_sensor_, data.power_available ? data.power.phase_b_power : NAN);
  publish(phase_c_power_sensor_, data.power_available ? data.power.phase_c_power : NAN);
  publish(voltage_phase_a_sensor_, data.power_available ? data.power.voltage_phase_a / 100.0f : NAN);
  publish(voltage_phase_b_sensor_, data.power_available ? data.power.voltage_phase_b / 100.0f : NAN);
  publish(voltage_phase_c_sensor_, data.power_available ? data.power.voltage_phase_c / 100.0f : NAN);
  publish(current_phase_a_sensor_, data.power_available ? data.power.current_phase_a / 1000.0f : NAN);
  publish(current_phase_b_sensor_, data.power_available ? data.power.current_phase_b / 1000.0f : NAN);
  publish(current_phase_c_sensor_, data.power_available ? data.power.current_phase_c / 1000.0f : NAN);
  publish(power_factor_total_sensor_, data.power_available ? data.power.power_factor_total / 10.0f : NAN);
  publish(power_factor_phase_a_sensor_, data.power_available ? data.power.power_factor_phase_a / 10.0f : NAN);
  publish(power_factor_phase_b_sensor_, data.power_available ? data.power.power_factor_phase_b / 10.0f : NAN);
  publish(power_factor_phase_c_sensor_, data.power_available ? data.power.power_factor_phase_c / 10.0f : NAN);
  publish(total_imported_wh_sensor_, data.energy_available ? data.energy.total_imported_wh : NAN);
  publish(total_exported_wh_sensor_, data.energy_available ? data.energy.total_exported_wh : NAN);
  publish(phase_a_imported_wh_sensor_, data.energy_available ? data.energy.phase_a_imported_wh : NAN);
  publish(phase_a_exported_wh_sensor_, data.energy_available ? data.energy.phase_a_exported_wh : NAN);
  publish(phase_b_imported_wh_sensor_, data.energy_available ? data.energy.phase_b_imported_wh : NAN);
  publish(phase_b_exported_wh_sensor_, data.energy_available ? data.energy.phase_b_exported_wh : NAN);
  publish(phase_c_imported_wh_sensor_, data.energy_available ? data.energy.phase_c_imported_wh : NAN);
  publish(phase_c_exported_wh_sensor_, data.energy_available ? data.energy.phase_c_exported_wh : NAN);

}

}  // namespace esphome::hoymiles_dtu_proxy

#include "hoymiles_dtu_gateway.h"
#include <cmath>
#include "esphome/components/network/util.h"
#include "esphome/core/log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

namespace esphome::hoymiles_dtu_gateway {

void DtuGateway::setup() {
  proxy_.init();
  ESP_ERROR_CHECK(rs485_.init(tx_pin_, rx_pin_) ? ESP_OK : ESP_FAIL);
  proxy_.start();
  ESP_ERROR_CHECK(xTaskCreate(
      [](void *arg) { static_cast<DtuGateway *>(arg)->rs485_task(); },
      "local_rs485_logic", 8192, this, 6, nullptr) == pdPASS ? ESP_OK : ESP_ERR_NO_MEM);
}

void DtuGateway::loop() {
  const bool ready = network::is_connected();
  if (online_ == ready) return;
  online_ = ready;
  proxy_.set_network_ready(ready);
}

void DtuGateway::update() {
  ProxyConnection::Snapshot s;
  if (!proxy_.try_snapshot(s)) return;
  if (proxy_connected_binary_sensor_) proxy_connected_binary_sensor_->publish_state(s.active);
  if (dtu_present_binary_sensor_) {
    using State = dtu::DtuPresence::State;
    dtu_present_binary_sensor_->publish_state(s.active && presence().state(s.role) == State::PRESENT);
  }
  if (role_text_sensor_) {
    const char *role = s.role == dtu::ClientRole::MASTER ? "MASTER" :
                       s.role == dtu::ClientRole::SLAVE ? "SLAVE" : "UNKNOWN";
    role_text_sensor_->publish_state(role);
  }
  if (cache_generation_sensor_) cache_generation_sensor_->publish_state(s.cache.newest_generation);
  if (cache_entries_sensor_) cache_entries_sensor_->publish_state(s.cache.count);
  if (fresh_entries_sensor_) fresh_entries_sensor_->publish_state(s.cache.fresh_count);
  if (proxy_receive_age_sensor_)
    proxy_receive_age_sensor_->publish_state(s.receive_age_us < 0 ? NAN : s.receive_age_us / 1e6f);
  if (proxy_sessions_sensor_) proxy_sessions_sensor_->publish_state(s.sessions);
}

}  // namespace esphome::hoymiles_dtu_gateway

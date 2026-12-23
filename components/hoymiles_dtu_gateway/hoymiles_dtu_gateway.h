#pragma once

#include "esphome/core/component.h"
#include "esphome/components/binary_sensor/binary_sensor.h"
#include "esphome/components/sensor/sensor.h"
#include "esphome/components/text_sensor/text_sensor.h"
#include "local_rs485.hpp"
#include "proxy_connection.hpp"

namespace esphome::hoymiles_dtu_gateway {

class DtuGateway : public PollingComponent {
 public:
  DtuGateway(const char *id, const char *host, uint16_t port, int tx, int rx,
             uint32_t probe_seconds, uint32_t absent_probe_seconds)
      : tx_pin_(tx), rx_pin_(rx), proxy_(rs485_.presence, id, host, port) {
    rs485_.presence.set_intervals(probe_seconds, absent_probe_seconds);
  }
  const dtu::DtuPresence &presence() const { return rs485_.presence; }
  uint32_t replies_sent() const { return rs485_.replies_sent.load(); }
  float get_setup_priority() const override { return setup_priority::AFTER_WIFI; }
  void setup() override;
  void loop() override;
  void update() override;

  SUB_BINARY_SENSOR(proxy_connected)
  SUB_BINARY_SENSOR(dtu_present)
  SUB_TEXT_SENSOR(role)
  SUB_SENSOR(cache_generation)
  SUB_SENSOR(cache_entries)
  SUB_SENSOR(fresh_entries)
  SUB_SENSOR(proxy_sessions)
  SUB_SENSOR(proxy_receive_age)

 protected:
  void rs485_task();
  const int tx_pin_, rx_pin_;
  LocalRs485 rs485_;
  ProxyConnection proxy_;
  bool online_{false};
};

}  // namespace esphome::hoymiles_dtu_gateway

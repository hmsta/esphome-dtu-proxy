#pragma once

#include "client_coordinator.hpp"
#include "meter_rs485.hpp"

class MeterPoller {
 public:
  explicit MeterPoller(ClientCoordinator &coordinator) : coordinator_(coordinator) {}
  bool init(int tx_pin, int rx_pin) { return meter_.init(tx_pin, rx_pin); }
  void run();

 private:
  ClientCoordinator &coordinator_;
  MeterRs485 meter_;
};

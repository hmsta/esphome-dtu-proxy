#pragma once

#include <cstddef>
#include <cstdint>

#include "../hoymiles_dtu_common/dtu_modbus.hpp"
#include "../hoymiles_dtu_common/dtu_rs485_echo.hpp"

class MeterRs485 {
 public:
  bool init(int tx_pin, int rx_pin);
  dtu::ModbusStatus query(const uint8_t* request, size_t request_len,
                          uint8_t* response, size_t response_capacity,
                          size_t& response_len, uint32_t timeout_ms);
  dtu::ModbusStatus query(const uint8_t* request, size_t request_len,
                          uint8_t* response, size_t response_capacity,
                          size_t& response_len, uint32_t timeout_ms,
                          dtu::ModbusValueDiagnostic* diagnostic);

 private:
  void drain_tx_echo(const uint8_t* data, size_t len);
  void queue_deferred_rx(const uint8_t* data, size_t len);
  bool read_response(const dtu::ModbusRequest& parsed_request, uint8_t* response,
                     size_t response_capacity, size_t& response_len,
                     int64_t deadline_us);

  dtu::Rs485TxEchoFilter tx_echo_filter_;
  uint8_t deferred_rx_[dtu::kMaxModbusFrameLength] = {};
  size_t deferred_rx_len_ = 0;
};

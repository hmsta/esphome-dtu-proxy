#pragma once

#include <cstddef>
#include <cstdint>

#include "../hoymiles_dtu_common/dtu_modbus.hpp"
#include "../hoymiles_dtu_common/dtu_rs485_echo.hpp"
#include "dtu_presence.hpp"

class LocalRs485 {
 public:
  bool init(int tx_pin, int rx_pin);
  bool read_request(uint8_t* request, size_t capacity, size_t& request_len,
                    uint32_t poll_ms);
  void send_response(const uint8_t* response, size_t response_len);
  void send_observed_transaction(const uint8_t* request, size_t request_len,
                                 const uint8_t* response, size_t response_len);
  void send_owner_nudge();
  dtu::DtuPresence::Send try_probe();
  dtu::DtuPresence presence;
  std::atomic<uint32_t> replies_sent{0};

 private:
  void wait_for_rtu_silence() const;
  void drain_tx_echo(const uint8_t* data, size_t len);
  void queue_deferred_rx(const uint8_t* data, size_t len);
  bool read_deferred_request(uint8_t* request, size_t& request_len);
  bool transmit(const uint8_t* data, size_t len);

  dtu::ModbusRequestStreamDecoder request_decoder_;
  dtu::Rs485TxEchoFilter tx_echo_filter_;
  static constexpr size_t kDeferredRxCapacity =
      dtu::kMaxModbusFrameLength * 2;
  uint8_t deferred_rx_[kDeferredRxCapacity] = {};
  size_t deferred_rx_len_ = 0;
  int64_t last_rx_us_ = 0;
};

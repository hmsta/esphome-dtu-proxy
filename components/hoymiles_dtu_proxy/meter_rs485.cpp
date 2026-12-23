#include "meter_rs485.hpp"

#include <algorithm>
#include <cstring>

#include "app_config.hpp"

#include "driver/uart.h"
#include "esp_log.h"
#include "esp_rom_sys.h"
#include "esp_timer.h"

namespace {
const char* TAG = "meter_rs485";
uart_port_t meter_uart() {
  return static_cast<uart_port_t>(app_config::kMeterUartPort);
}
}  // namespace

bool MeterRs485::init(int tx_pin, int rx_pin) {
  uart_config_t uart_config = {};
  uart_config.baud_rate = app_config::kMeterBaud;
  uart_config.data_bits = UART_DATA_8_BITS;
  uart_config.parity = UART_PARITY_DISABLE;
  uart_config.stop_bits = UART_STOP_BITS_1;
  uart_config.flow_ctrl = UART_HW_FLOWCTRL_DISABLE;
  uart_config.source_clk = UART_SCLK_DEFAULT;

  ESP_ERROR_CHECK(uart_driver_install(meter_uart(), 512, 512, 0, nullptr, 0));
  ESP_ERROR_CHECK(uart_param_config(meter_uart(), &uart_config));
  ESP_ERROR_CHECK(uart_set_pin(meter_uart(), tx_pin, rx_pin,
                               UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE));

  ESP_LOGI(TAG, "meter RS485 UART%d %d baud tx=%d rx=%d direction=automatic",
           app_config::kMeterUartPort, app_config::kMeterBaud, tx_pin, rx_pin);
  return true;
}

dtu::ModbusStatus MeterRs485::query(const uint8_t* request, size_t request_len,
                                    uint8_t* response, size_t response_capacity,
                                    size_t& response_len,
                                    uint32_t timeout_ms) {
  return query(request, request_len, response, response_capacity, response_len,
               timeout_ms, nullptr);
}

dtu::ModbusStatus MeterRs485::query(
    const uint8_t* request, size_t request_len, uint8_t* response,
    size_t response_capacity, size_t& response_len, uint32_t timeout_ms,
    dtu::ModbusValueDiagnostic* diagnostic) {
  if (diagnostic != nullptr) *diagnostic = {};
  response_len = 0;
  dtu::ModbusRequest parsed_request;
  dtu::ModbusStatus status =
      dtu::parse_request_any_slave(request, request_len, parsed_request);
  if (status != dtu::ModbusStatus::OK) return status;

  uart_flush_input(meter_uart());
  tx_echo_filter_.reset();
  deferred_rx_len_ = 0;
  const int written = uart_write_bytes(meter_uart(), request, request_len);
  const esp_err_t tx_done =
      uart_wait_tx_done(meter_uart(), pdMS_TO_TICKS(50));
  const int64_t response_deadline_us =
      esp_timer_get_time() + int64_t(timeout_ms) * 1000;
  if (written > 0) {
    drain_tx_echo(request, static_cast<size_t>(written));
  }
  const bool tx_ok = written == static_cast<int>(request_len) && tx_done == ESP_OK;
  if (!tx_ok) return dtu::ModbusStatus::TOO_SHORT;

  if (!read_response(parsed_request, response, response_capacity, response_len,
                     response_deadline_us)) {
    return dtu::ModbusStatus::TOO_SHORT;
  }
  const dtu::ModbusStatus response_status =
      dtu::validate_response(response, response_len, parsed_request,
                             diagnostic);
  return response_status;
}

void MeterRs485::drain_tx_echo(const uint8_t* data, size_t len) {
  if (data == nullptr || len == 0) return;
  const int64_t deadline_us =
      esp_timer_get_time() + int64_t(app_config::kMeterTxEchoDrainMs) * 1000;
  if (!tx_echo_filter_.expect(data, len, deadline_us)) {
    ESP_LOGE(TAG, "cannot arm meter TX echo filter len=%u",
             static_cast<unsigned>(len));
    tx_echo_filter_.reset();
    return;
  }

  uint8_t raw[64] = {};
  uint8_t filtered[dtu::Rs485TxEchoFilter::kMaxExpectedLength + sizeof(raw)] = {};
  auto process_echo_bytes = [&](int got, int64_t observed_us) {
    size_t filtered_len = 0;
    const int64_t filter_time_us =
        observed_us <= deadline_us ? observed_us : deadline_us;
    if (!tx_echo_filter_.process(raw, static_cast<size_t>(got),
                                 filter_time_us, filtered, sizeof(filtered),
                                 filtered_len)) {
      ESP_LOGE(TAG, "meter TX echo filter overflow");
      tx_echo_filter_.reset();
      queue_deferred_rx(raw, static_cast<size_t>(got));
      return false;
    }
    queue_deferred_rx(filtered, filtered_len);
    return true;
  };

  while (tx_echo_filter_.active() && esp_timer_get_time() <= deadline_us) {
    const int got = uart_read_bytes(meter_uart(), raw, sizeof(raw), 0);
    if (got <= 0) {
      esp_rom_delay_us(100);
      continue;
    }
    if (!process_echo_bytes(got, esp_timer_get_time())) return;
  }

  while (tx_echo_filter_.active()) {
    const int got = uart_read_bytes(meter_uart(), raw, sizeof(raw), 0);
    if (got <= 0) break;
    if (!process_echo_bytes(got, deadline_us)) return;
  }

  size_t filtered_len = 0;
  if (!tx_echo_filter_.expire(deadline_us + 1, filtered, sizeof(filtered),
                              filtered_len)) {
    ESP_LOGE(TAG, "meter TX echo filter expiry overflow");
    tx_echo_filter_.reset();
    return;
  }
  queue_deferred_rx(filtered, filtered_len);
}

void MeterRs485::queue_deferred_rx(const uint8_t* data, size_t len) {
  if (data == nullptr || len == 0) return;
  if (len > sizeof(deferred_rx_) - deferred_rx_len_) {
    ESP_LOGE(TAG, "deferred meter RX overflow");
    deferred_rx_len_ = 0;
    return;
  }
  std::memcpy(deferred_rx_ + deferred_rx_len_, data, len);
  deferred_rx_len_ += len;
}

bool MeterRs485::read_response(const dtu::ModbusRequest& parsed_request,
                               uint8_t* response, size_t response_capacity,
                               size_t& response_len, int64_t deadline_us) {
  size_t expected_len = dtu::expected_modbus_response_length(
      parsed_request, nullptr, 0);
  if (response == nullptr || expected_len == 0 ||
      expected_len > response_capacity) {
    return false;
  }

  auto update_expected_length = [&]() {
    if (response_len < 2) return true;
    expected_len = dtu::expected_modbus_response_length(
        parsed_request, response, response_len);
    return expected_len != 0 && expected_len <= response_capacity;
  };
  auto receive_target = [&]() {
    return response_len < 2 ? size_t(2) : expected_len;
  };

  while (deferred_rx_len_ > 0 && response_len < receive_target()) {
    const size_t copy_len = std::min(
        deferred_rx_len_, receive_target() - response_len);
    std::memcpy(response + response_len, deferred_rx_, copy_len);
    response_len += copy_len;
    deferred_rx_len_ -= copy_len;
    if (deferred_rx_len_ > 0) {
      std::memmove(deferred_rx_, deferred_rx_ + copy_len, deferred_rx_len_);
    }
    if (!update_expected_length()) return false;
  }

  while (esp_timer_get_time() < deadline_us && response_len < receive_target()) {
    const size_t target = receive_target();
    const int got = uart_read_bytes(meter_uart(), response + response_len,
                                    target - response_len,
                                    pdMS_TO_TICKS(10));
    if (got <= 0) continue;
    response_len += size_t(got);
    if (!update_expected_length()) return false;
  }
  return response_len == expected_len;
}

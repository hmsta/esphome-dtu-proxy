#include "local_rs485.hpp"

#include <cstring>

#include "app_config.hpp"
#include "driver/uart.h"
#include "esp_log.h"
#include "esp_rom_sys.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"

namespace {
const char* TAG = "local_rs485";
uart_port_t local_uart() {
  return static_cast<uart_port_t>(app_config::kLocalUartPort);
}
}  // namespace

bool LocalRs485::init(int tx_pin, int rx_pin) {
  uart_config_t uart_config = {};
  uart_config.baud_rate = app_config::kLocalBaud;
  uart_config.data_bits = UART_DATA_8_BITS;
  uart_config.parity = UART_PARITY_DISABLE;
  uart_config.stop_bits = UART_STOP_BITS_1;
  uart_config.flow_ctrl = UART_HW_FLOWCTRL_DISABLE;
  uart_config.source_clk = UART_SCLK_DEFAULT;

  ESP_ERROR_CHECK(uart_driver_install(local_uart(), 512, 512, 0, nullptr, 0));
  ESP_ERROR_CHECK(uart_param_config(local_uart(), &uart_config));
  ESP_ERROR_CHECK(uart_set_pin(local_uart(), tx_pin, rx_pin,
                               UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE));

  ESP_LOGI(TAG, "local RS485 UART%d ready tx=%d rx=%d direction=automatic",
           app_config::kLocalUartPort, tx_pin, rx_pin);
  return true;
}

bool LocalRs485::read_request(uint8_t* request, size_t capacity,
                              size_t& request_len, uint32_t poll_ms) {
  request_len = 0;
  if (capacity < dtu::kModbusRequestLength) return false;
  if (request_decoder_.push(nullptr, 0, request)) {
    request_len = dtu::kModbusRequestLength;
    return true;
  }
  if (read_deferred_request(request, request_len)) return true;

  uint8_t chunk[dtu::kModbusRequestLength] = {};
  int got = uart_read_bytes(local_uart(), chunk, sizeof(chunk),
                            pdMS_TO_TICKS(poll_ms));
  if (got <= 0) return false;

  const int64_t assembly_deadline_us =
      esp_timer_get_time() +
      int64_t(app_config::kLocalFrameAssemblyTimeoutMs) * 1000LL;
  while (got > 0) {
    last_rx_us_ = esp_timer_get_time();
    presence.observe(chunk, size_t(got), last_rx_us_);
    if (request_decoder_.push(chunk, size_t(got), request)) {
      request_len = dtu::kModbusRequestLength;
      return true;
    }

    const int64_t remaining_us = assembly_deadline_us - esp_timer_get_time();
    if (remaining_us <= 0) break;
    const uint32_t remaining_ms =
        static_cast<uint32_t>((remaining_us + 999) / 1000);
    got = uart_read_bytes(local_uart(), chunk, sizeof(chunk),
                          pdMS_TO_TICKS(remaining_ms));
  }
  return false;
}

void LocalRs485::send_response(const uint8_t* response, size_t response_len) {
  wait_for_rtu_silence();
  if (transmit(response, response_len)) ++replies_sent;
}

void LocalRs485::send_observed_transaction(const uint8_t* request,
                                           size_t request_len,
                                           const uint8_t* response,
                                           size_t response_len) {
  transmit(request, request_len);
  vTaskDelay(pdMS_TO_TICKS(20));
  transmit(response, response_len);
}

void LocalRs485::send_owner_nudge() {
  const uint8_t nudge = app_config::kOwnerNudgeByte;
  transmit(&nudge, 1);
}

void LocalRs485::wait_for_rtu_silence() const {
  if (last_rx_us_ <= 0) return;
  const int64_t remaining_us =
      int64_t(app_config::kLocalRtuSilentIntervalUs) -
      (esp_timer_get_time() - last_rx_us_);
  if (remaining_us > 0) {
    esp_rom_delay_us(static_cast<uint32_t>(remaining_us));
  }
}

void LocalRs485::drain_tx_echo(const uint8_t* data, size_t len) {
  if (data == nullptr || len == 0) return;
  const int64_t deadline_us =
      esp_timer_get_time() + int64_t(app_config::kLocalTxEchoDrainMs) * 1000;
  if (!tx_echo_filter_.expect(data, len, deadline_us)) {
    ESP_LOGE(TAG, "cannot arm RS485 TX echo filter len=%u",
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
      ESP_LOGE(TAG, "RS485 TX echo filter overflow");
      tx_echo_filter_.reset();
      queue_deferred_rx(raw, static_cast<size_t>(got));
      return false;
    }
    queue_deferred_rx(filtered, filtered_len);
    return true;
  };

  while (tx_echo_filter_.active() && esp_timer_get_time() <= deadline_us) {
    const int got = uart_read_bytes(local_uart(), raw, sizeof(raw), 0);
    if (got <= 0) {
      esp_rom_delay_us(100);
      continue;
    }
    if (!process_echo_bytes(got, esp_timer_get_time())) return;
  }

  while (tx_echo_filter_.active()) {
    const int got = uart_read_bytes(local_uart(), raw, sizeof(raw), 0);
    if (got <= 0) break;
    if (!process_echo_bytes(got, deadline_us)) return;
  }

  size_t filtered_len = 0;
  if (!tx_echo_filter_.expire(deadline_us + 1, filtered, sizeof(filtered),
                              filtered_len)) {
    ESP_LOGE(TAG, "RS485 TX echo filter expiry overflow");
    tx_echo_filter_.reset();
    return;
  }
  queue_deferred_rx(filtered, filtered_len);
}

void LocalRs485::queue_deferred_rx(const uint8_t* data, size_t len) {
  if (data == nullptr || len == 0) return;
  if (len > kDeferredRxCapacity - deferred_rx_len_) {
    ESP_LOGE(TAG, "deferred RS485 RX overflow; resetting decoder");
    deferred_rx_len_ = 0;
    request_decoder_.reset();
    return;
  }
  std::memcpy(deferred_rx_ + deferred_rx_len_, data, len);
  deferred_rx_len_ += len;
}

bool LocalRs485::read_deferred_request(uint8_t* request,
                                       size_t& request_len) {
  while (deferred_rx_len_ > 0) {
    const uint8_t next = deferred_rx_[0];
    --deferred_rx_len_;
    if (deferred_rx_len_ > 0) {
      std::memmove(deferred_rx_, deferred_rx_ + 1, deferred_rx_len_);
    }
    last_rx_us_ = esp_timer_get_time();
    presence.observe(&next, 1, last_rx_us_);
    if (request_decoder_.push(&next, 1, request)) {
      request_len = dtu::kModbusRequestLength;
      return true;
    }
  }
  return false;
}

dtu::DtuPresence::Send LocalRs485::try_probe() {
  using Send = dtu::DtuPresence::Send;
  size_t buffered = 0;
  if (deferred_rx_len_ || uart_get_buffered_data_len(local_uart(), &buffered) != ESP_OK ||
      buffered || esp_timer_get_time() - last_rx_us_ < 120000) return Send::BUSY;
  return transmit(dtu::kDtuProbe, sizeof(dtu::kDtuProbe)) ? Send::SENT : Send::FAILED;
}

bool LocalRs485::transmit(const uint8_t* data, size_t len) {
  if (len == 0) return false;
  if (data == nullptr) {
    ESP_LOGE(TAG, "refusing null RS485 frame len=%u",
             static_cast<unsigned>(len));
    return false;
  }

  const uint32_t timeout_ms = dtu::modbus_rtu_tx_timeout_ms(
      len, app_config::kLocalBaud,
      app_config::kLocalUartBitsPerCharacter,
      app_config::kLocalTxCompletionMarginMs);
  const int written = uart_write_bytes(local_uart(), data, len);
  if (written != static_cast<int>(len)) {
    ESP_LOGE(TAG, "RS485 UART write failed written=%d expected=%u", written,
             static_cast<unsigned>(len));
  }
  const esp_err_t wait_result = uart_wait_tx_done(
      local_uart(), pdMS_TO_TICKS(timeout_ms) + 1);
  if (written > 0) {
    drain_tx_echo(data, static_cast<size_t>(written));
  }
  const bool tx_ok = written == static_cast<int>(len) && wait_result == ESP_OK;
  if (wait_result != ESP_OK) {
    ESP_LOGE(TAG, "RS485 TX completion failed len=%u timeout=%ums: %s",
             static_cast<unsigned>(len), static_cast<unsigned>(timeout_ms),
             esp_err_to_name(wait_result));
  }
  return tx_ok;
}

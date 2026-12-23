#include "proxy_connection.hpp"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <vector>

#include <fcntl.h>

#include "app_config.hpp"
#include "../hoymiles_dtu_common/dtu_socket_policy.hpp"
#include "esp_err.h"
#include "esp_log.h"
#include "esp_random.h"
#include "esp_timer.h"
#include "esp_wifi.h"
#include "freertos/FreeRTOS.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "lwip/inet.h"
#include "lwip/sockets.h"
#include "lwip/tcp.h"

namespace {
const char* TAG = "proxy_conn";
SemaphoreHandle_t sem(void* mutex) {
  return static_cast<SemaphoreHandle_t>(mutex);
}
QueueHandle_t queue(void* handle) {
  return static_cast<QueueHandle_t>(handle);
}
uint64_t now_ms() {
  return uint64_t(esp_timer_get_time() / 1000);
}

uint32_t elapsed_ms_ceil(int64_t started_us) {
  const int64_t elapsed_us = esp_timer_get_time() - started_us;
  if (elapsed_us <= 0) return 0;
  const uint64_t elapsed_ms = (uint64_t(elapsed_us) + 999) / 1000;
  return elapsed_ms > UINT32_MAX ? UINT32_MAX
                                 : static_cast<uint32_t>(elapsed_ms);
}

}  // namespace

void ProxyConnection::init() {
  mutex_ = xSemaphoreCreateMutex();
  send_mutex_ = xSemaphoreCreateMutex();
  bus_role_mutex_ = xSemaphoreCreateMutex();
  local_request_queue_ = xQueueCreate(
      app_config::kLocalRequestReportQueueDepth, sizeof(LocalRequestReport));
  ESP_ERROR_CHECK(mutex_ != nullptr && send_mutex_ != nullptr &&
                          bus_role_mutex_ != nullptr &&
                          local_request_queue_ != nullptr
                      ? ESP_OK
                      : ESP_ERR_NO_MEM);
}

void ProxyConnection::start() {
  ESP_ERROR_CHECK(xTaskCreate(&ProxyConnection::task_trampoline, "proxy_conn",
                              8192, this, 5, nullptr) == pdPASS
                      ? ESP_OK
                      : ESP_ERR_NO_MEM);
}

bool ProxyConnection::control_session_active() const {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool active = connected_ && control_session_active_;
  xSemaphoreGive(sem(mutex_));
  return active;
}

dtu::ClientRole ProxyConnection::role() const {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const dtu::ClientRole value = protocol_.role;
  xSemaphoreGive(sem(mutex_));
  return value;
}

bool ProxyConnection::committed_cache_for(const dtu::ModbusRequest& request,
                                          dtu::CacheEntry& out) const {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const dtu::CacheEntry* entry = committed_.find(request);
  const bool valid = entry != nullptr;
  if (valid) out = *entry;
  xSemaphoreGive(sem(mutex_));
  return valid;
}

bool ProxyConnection::newest_dynamic_cache(dtu::CacheEntry& out) const {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const dtu::CacheEntry* entry = committed_.newest_dynamic_fresh(now_ms());
  const bool valid = entry != nullptr;
  if (valid) out = *entry;
  xSemaphoreGive(sem(mutex_));
  return valid;
}

bool ProxyConnection::report_local_request(const uint8_t* request,
                                           size_t request_len) {
  if (request == nullptr || request_len == 0 ||
      request_len > dtu::kModbusRequestLength || local_request_queue_ == nullptr) {
    return false;
  }
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool connected = connected_;
  xSemaphoreGive(sem(mutex_));
  if (!connected) return false;

  LocalRequestReport report;
  report.length = static_cast<uint8_t>(request_len);
  std::memcpy(report.bytes, request, request_len);
  return xQueueSend(queue(local_request_queue_), &report, 0) == pdTRUE;
}

bool ProxyConnection::begin_bus_action(dtu::ClientRole expected_role) {
  if (bus_role_mutex_ == nullptr || mutex_ == nullptr) return false;
  xSemaphoreTake(sem(bus_role_mutex_), portMAX_DELAY);
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool allowed =
      dtu::client_bus_action_role_matches(protocol_.role, expected_role);
  xSemaphoreGive(sem(mutex_));
  if (!allowed) xSemaphoreGive(sem(bus_role_mutex_));
  return allowed;
}

void ProxyConnection::end_bus_action() {
  if (bus_role_mutex_ != nullptr) xSemaphoreGive(sem(bus_role_mutex_));
}

void ProxyConnection::set_network_ready(bool ready) {
  if (mutex_ == nullptr) return;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  network_ready_ = ready;
  xSemaphoreGive(sem(mutex_));
  if (!ready) {
    close_socket(dtu::ClientTcpDisconnectReason::NETWORK_DOWN);
  }
}

bool ProxyConnection::try_snapshot(Snapshot& out) const {
  if (xSemaphoreTake(sem(mutex_), 0) != pdTRUE) return false;
  const int64_t now_us = esp_timer_get_time();
  const bool active = connected_ && control_session_active_;
  const bool known = active && last_proxy_rx_us_ > 0 && last_proxy_rx_us_ <= now_us;
  out = {active, protocol_.role, committed_.stats(now_us / 1000), tcp_session_successes_,
         known ? now_us - last_proxy_rx_us_ : -1};
  xSemaphoreGive(sem(mutex_));
  return true;
}

void ProxyConnection::task_trampoline(void* arg) {
  static_cast<ProxyConnection*>(arg)->task();
}

void ProxyConnection::task() {
  while (true) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const bool network_ready = network_ready_;
    xSemaphoreGive(sem(mutex_));
    if (!network_ready) {
      wait_before_reconnect(false);
      continue;
    }

    const bool socket_connected = connect_socket();
    int32_t hello_send_error = 0;
    const bool hello_sent = socket_connected && send_hello(hello_send_error);
    if (!socket_connected) {
      wait_before_reconnect(true);
      continue;
    }
    if (!hello_sent) {
      close_socket(dtu::ClientTcpDisconnectReason::HELLO_SEND_FAILED,
                   hello_send_error);
      wait_before_reconnect(true);
      continue;
    }

    dtu::StreamDecoder decoder(dtu::kControlProtocolMaxPayloadLength);
    uint8_t buffer[512];
    int64_t next_status_us = esp_timer_get_time();
    dtu::ClientTcpDisconnectReason disconnect_reason =
        dtu::ClientTcpDisconnectReason::NONE;
    int32_t disconnect_error = 0;
    while (true) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      const int current_sock = sock_;
      xSemaphoreGive(sem(mutex_));
      if (current_sock < 0) break;
      const int got = recv(current_sock, buffer, sizeof(buffer), MSG_DONTWAIT);
      if (got > 0) {
        dtu::Message msg;
        dtu::DecodeStatus status = decoder.push(buffer, got, msg);
        while (status == dtu::DecodeStatus::OK) {
          handle_message(msg);
          status = decoder.push(nullptr, 0, msg);
        }
      } else if (got == 0) {
        disconnect_reason = dtu::ClientTcpDisconnectReason::PEER_CLOSED;
        break;
      } else if (!dtu::socket_receive_retry_allowed(errno)) {
        disconnect_reason = dtu::ClientTcpDisconnectReason::RECEIVE_ERROR;
        disconnect_error = errno;
        break;
      }

      if (proxy_watchdog_expired()) {
        ESP_LOGW(TAG, "proxy watchdog timeout; demoting local role");
        disconnect_reason = dtu::ClientTcpDisconnectReason::PROXY_WATCHDOG;
        break;
      }

      int32_t local_report_send_error = 0;
      if (!send_next_local_request_report(local_report_send_error)) {
        disconnect_reason =
            dtu::ClientTcpDisconnectReason::LOCAL_REPORT_SEND_FAILED;
        disconnect_error = local_report_send_error;
        break;
      }

      if (esp_timer_get_time() >= next_status_us) {
        if (!send_status(disconnect_error)) {
          disconnect_reason =
              dtu::ClientTcpDisconnectReason::STATUS_SEND_FAILED;
          break;
        }
        next_status_us =
            esp_timer_get_time() + int64_t(app_config::kStatusIntervalMs) * 1000;
      }
      vTaskDelay(pdMS_TO_TICKS(20));
    }
    close_socket(disconnect_reason, disconnect_error);
    wait_before_reconnect(true);
  }
}

void ProxyConnection::wait_before_reconnect(bool count_failure) {
  uint32_t delay_ms = app_config::kReconnectDelayMs;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  if (count_failure) {
    delay_ms = dtu::client_tcp_reconnect_backoff_next(
        tcp_reconnect_backoff_, app_config::kReconnectDelayMs,
        app_config::kReconnectMaximumMs, app_config::kReconnectJitterMs,
        esp_random());
  }
  xSemaphoreGive(sem(mutex_));
  vTaskDelay(pdMS_TO_TICKS(delay_ms));
}

bool ProxyConnection::connect_socket() {
  sockaddr_in dest = {};
  dest.sin_family = AF_INET;
  dest.sin_port = htons(proxy_port_);
  if (inet_pton(AF_INET, proxy_host_, &dest.sin_addr) != 1) return false;

  const int sock = socket(AF_INET, SOCK_STREAM, IPPROTO_IP);
  if (sock < 0) return false;

  const int tcp_no_delay = 1;
  if (setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &tcp_no_delay,
                 sizeof(tcp_no_delay)) != 0) {
    ESP_LOGW(TAG, "TCP_NODELAY setup failed errno=%d; continuing", errno);
  }

  const int original_flags = fcntl(sock, F_GETFL, 0);
  if (original_flags < 0 ||
      fcntl(sock, F_SETFL, original_flags | O_NONBLOCK) != 0) {
    close(sock);
    return false;
  }

  timeval timeout = {};
  timeout.tv_sec = 0;
  timeout.tv_usec = 250000;
  setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  if (!network_ready_) {
    xSemaphoreGive(sem(mutex_));
    close(sock);
    return false;
  }
  sock_ = sock;
  ++socket_epoch_;
  const uint32_t socket_epoch = socket_epoch_;
  connected_ = false;
  xSemaphoreGive(sem(mutex_));

  int connect_result =
      connect(sock, reinterpret_cast<sockaddr*>(&dest), sizeof(dest));
  if (connect_result != 0 && errno != EINPROGRESS && errno != EWOULDBLOCK) {
    close_socket();
    return false;
  }

  const int64_t deadline_us =
      esp_timer_get_time() + int64_t(app_config::kProxyConnectTimeoutMs) * 1000;
  while (connect_result != 0) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const bool still_owner = sock_ == sock && socket_epoch_ == socket_epoch;
    const bool network_ready = network_ready_;
    xSemaphoreGive(sem(mutex_));
    if (!still_owner || !network_ready) {
      close_socket();
      return false;
    }

    const int64_t remaining_us = deadline_us - esp_timer_get_time();
    if (remaining_us <= 0) {
      close_socket();
      return false;
    }

    timeval wait = {};
    wait.tv_sec = static_cast<long>(remaining_us / 1000000);
    wait.tv_usec = static_cast<long>(remaining_us % 1000000);
    fd_set write_set;
    fd_set error_set;
    FD_ZERO(&write_set);
    FD_ZERO(&error_set);
    FD_SET(sock, &write_set);
    FD_SET(sock, &error_set);
    const int selected =
        select(sock + 1, nullptr, &write_set, &error_set, &wait);
    if (selected < 0 && errno == EINTR) continue;
    if (selected <= 0) {
      close_socket();
      return false;
    }

    int socket_error = 0;
    socklen_t socket_error_len = sizeof(socket_error);
    if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &socket_error,
                   &socket_error_len) != 0 ||
        socket_error != 0) {
      close_socket();
      return false;
    }
    connect_result = 0;
  }

  if (fcntl(sock, F_SETFL, original_flags) != 0) {
    close_socket();
    return false;
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool still_owner = sock_ == sock && socket_epoch_ == socket_epoch &&
                           network_ready_;
  if (still_owner) {
    connected_ = true;
    control_session_active_ = false;
    last_proxy_rx_us_ = esp_timer_get_time();
  }
  xSemaphoreGive(sem(mutex_));
  if (!still_owner) {
    close_socket();
    return false;
  }

  ESP_LOGI(TAG, "Gateway %s connected to proxy %s:%u", gateway_id_, proxy_host_, proxy_port_);
  return true;
}

void ProxyConnection::close_socket(dtu::ClientTcpDisconnectReason reason,
                                   int32_t error) {
  if (bus_role_mutex_ == nullptr || send_mutex_ == nullptr || mutex_ == nullptr) {
    return;
  }
  int sock = -1;
  xSemaphoreTake(sem(bus_role_mutex_), portMAX_DELAY);
  xSemaphoreTake(sem(send_mutex_), portMAX_DELAY);
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  sock = sock_;
  sock_ = -1;
  ++socket_epoch_;
  connected_ = false;
  control_session_active_ = false;
  last_proxy_rx_us_ = 0;
  dtu::client_clear_prepared(protocol_);
  protocol_.role = dtu::ClientRole::UNKNOWN;
  xSemaphoreGive(sem(mutex_));
  if (sock >= 0) {
    shutdown(sock, SHUT_RDWR);
    close(sock);
  }
  xSemaphoreGive(sem(send_mutex_));
  xSemaphoreGive(sem(bus_role_mutex_));
  if (local_request_queue_ != nullptr) xQueueReset(queue(local_request_queue_));
  if (sock >= 0)
    ESP_LOGW(TAG, "proxy disconnected: %s, errno=%d",
             dtu::client_tcp_disconnect_reason_name(reason), static_cast<int>(error));
}

bool ProxyConnection::send_message(dtu::MessageType type, uint64_t sequence,
                                   uint64_t generation,
                                   const std::vector<uint8_t>& payload,
                                   int32_t* error) {
  if (error != nullptr) *error = 0;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const int sock = sock_;
  const uint64_t session = protocol_.session_id;
  const bool connected = connected_;
  const uint32_t socket_epoch = socket_epoch_;
  xSemaphoreGive(sem(mutex_));
  if (sock < 0 || !connected) {
    if (error != nullptr) *error = ENOTCONN;
    return false;
  }

  dtu::Message msg;
  msg.header.type = type;
  msg.header.session_id = session;
  msg.header.sequence_number = sequence;
  msg.header.cache_generation = generation;
  msg.payload = payload;
  const std::vector<uint8_t> frame = dtu::encode_message(msg);

  if (send_mutex_ == nullptr) {
    if (error != nullptr) *error = EINVAL;
    return false;
  }
  xSemaphoreTake(sem(send_mutex_), portMAX_DELAY);
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool still_owner = sock_ == sock && socket_epoch_ == socket_epoch;
  xSemaphoreGive(sem(mutex_));
  bool ok = still_owner;
  int32_t send_error = still_owner ? 0 : ECANCELED;
  size_t sent_total = 0;
  const int64_t send_started_us = esp_timer_get_time();
  while (ok && sent_total < frame.size()) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const bool still_current = sock_ == sock && socket_epoch_ == socket_epoch;
    xSemaphoreGive(sem(mutex_));
    if (!still_current) {
      ok = false;
      send_error = ECANCELED;
      break;
    }
    const int sent = send(sock, frame.data() + sent_total,
                          frame.size() - sent_total, 0);
    if (sent < 0) {
      const int current_error = errno != 0 ? errno : EIO;
      const uint32_t send_elapsed_ms = elapsed_ms_ceil(send_started_us);
      if (dtu::socket_send_retry_allowed(current_error, send_elapsed_ms)) {
        vTaskDelay(pdMS_TO_TICKS(dtu::kControlSocketSendRetryDelayMs));
        continue;
      }
      ok = false;
      send_error = current_error;
      break;
    }
    if (sent == 0) {
      ok = false;
      send_error = EPIPE;
      break;
    }
    sent_total += size_t(sent);
  }
  xSemaphoreGive(sem(send_mutex_));
  if (error != nullptr) *error = send_error;
  return ok;
}

bool ProxyConnection::send_hello(int32_t& send_error) {
  std::vector<uint8_t> payload(16, 0);
  std::strncpy(reinterpret_cast<char*>(payload.data()), gateway_id_,
               payload.size() - 1);
  return send_message(dtu::MessageType::HELLO, 0, 0, payload, &send_error);
}

bool ProxyConnection::send_status(int32_t& send_error) {
  wifi_ap_record_t ap = {};
  const bool wifi_connected = esp_wifi_sta_get_ap_info(&ap) == ESP_OK;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const uint64_t committed_generation = protocol_.last_commit_generation;
  const bool report_presence = control_session_active_ && presence_status_enabled_ &&
                               protocol_.role == dtu::ClientRole::SLAVE;
  const bool present = presence_.state(dtu::ClientRole::SLAVE) == dtu::DtuPresence::State::PRESENT;
  xSemaphoreGive(sem(mutex_));
  const std::vector<uint8_t> payload =
      wifi_connected
          ? dtu::make_wifi_status_payload(
                ap.rssi, nullptr, 0, dtu::kProxyWatchdogTimeoutMs,
                report_presence ? &present : nullptr)
          : std::vector<uint8_t>{};
  return send_message(dtu::MessageType::STATUS, 0, committed_generation, payload, &send_error);
}

bool ProxyConnection::send_next_local_request_report(int32_t& send_error) {
  send_error = 0;
  if (local_request_queue_ == nullptr) return true;
  LocalRequestReport report;
  if (xQueuePeek(queue(local_request_queue_), &report, 0) != pdTRUE) return true;
  const std::vector<uint8_t> payload(report.bytes,
                                     report.bytes + report.length);
  if (!send_message(dtu::MessageType::LOCAL_REQUEST_REPORT, 0, 0, payload,
                    &send_error)) return false;
  xQueueReceive(queue(local_request_queue_), &report, 0);
  return true;
}

bool ProxyConnection::proxy_watchdog_expired() const {
  const int64_t now_us = esp_timer_get_time();
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool expired = dtu::client_proxy_watchdog_expired(
      connected_, last_proxy_rx_us_, now_us, dtu::kProxyWatchdogTimeoutMs);
  xSemaphoreGive(sem(mutex_));
  return expired;
}

void ProxyConnection::handle_message(const dtu::Message& msg) {
  if (msg.header.type == dtu::MessageType::HELLO_ACK) {
    xSemaphoreTake(sem(bus_role_mutex_), portMAX_DELAY);
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    dtu::client_reset_session(protocol_, msg.header.session_id);
    committed_.clear();
    presence_status_enabled_ = msg.payload.size() == 1 &&
                               msg.payload[0] == dtu::kPresenceStatusVersion;
    control_session_active_ = true;
    last_proxy_rx_us_ = esp_timer_get_time();
    dtu::client_tcp_reconnect_backoff_reset(tcp_reconnect_backoff_);
    ++tcp_session_successes_;
    xSemaphoreGive(sem(mutex_));
    xSemaphoreGive(sem(bus_role_mutex_));
    return;
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool session_valid =
      dtu::client_session_valid(protocol_, msg.header.session_id);
  xSemaphoreGive(sem(mutex_));
  if (!session_valid) {
    ESP_LOGW(TAG, "ignore message with wrong session");
    return;
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  last_proxy_rx_us_ = esp_timer_get_time();
  xSemaphoreGive(sem(mutex_));

  if (msg.header.type == dtu::MessageType::ROLE_SET) {
    dtu::ClientRole new_role;
    xSemaphoreTake(sem(bus_role_mutex_), portMAX_DELAY);
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const bool accepted =
        dtu::client_apply_role_set(protocol_, msg.payload, new_role);
    xSemaphoreGive(sem(mutex_));
    xSemaphoreGive(sem(bus_role_mutex_));
    if (accepted) {
      ESP_LOGI(TAG, "role=%u", unsigned(new_role));
    }
  } else if (msg.header.type == dtu::MessageType::PREPARE_CACHE) {
    handle_prepare(msg);
  } else if (msg.header.type == dtu::MessageType::COMMIT_CACHE) {
    handle_commit(msg);
  } else if (msg.header.type == dtu::MessageType::ABORT) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    dtu::client_apply_abort(protocol_, msg.header.sequence_number);
    xSemaphoreGive(sem(mutex_));
  }
}

void ProxyConnection::handle_prepare(const dtu::Message& msg) {
  dtu::ClientPrepareResult result = dtu::ClientPrepareResult::REJECT;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  result = dtu::client_prepare_cache(protocol_, msg, now_ms());
  xSemaphoreGive(sem(mutex_));

  const bool ready = result == dtu::ClientPrepareResult::READY;
  send_message(ready ? dtu::MessageType::READY : dtu::MessageType::PREPARE_REJECT,
               msg.header.sequence_number, msg.header.cache_generation, {});
}

void ProxyConnection::handle_commit(const dtu::Message& msg) {
  dtu::ClientCommitResult result = dtu::ClientCommitResult::REJECT;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  result = dtu::client_apply_commit(protocol_, committed_, msg.header);
  xSemaphoreGive(sem(mutex_));

  send_message(result == dtu::ClientCommitResult::REJECT
                   ? dtu::MessageType::COMMIT_REJECT
                   : dtu::MessageType::COMMIT_ACK,
               msg.header.sequence_number, msg.header.cache_generation, {});
}

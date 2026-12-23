#include "coordinator_internal.hpp"
#include <cerrno>
#include <new>
#include "../hoymiles_dtu_common/dtu_socket_policy.hpp"
#include "esp_heap_caps.h"
#include "esp_system.h"
#include "lwip/tcp.h"

using namespace coordinator_detail;

namespace {
struct ClientTaskContext {
  ClientCoordinator* coordinator;
  int sock;
};

void close_rejected_client_socket(int sock) {
  if (sock < 0) return;
  linger abortive = {};
  abortive.l_onoff = 1;
  abortive.l_linger = 0;
  if (setsockopt(sock, SOL_SOCKET, SO_LINGER, &abortive, sizeof(abortive)) != 0) {
    shutdown(sock, SHUT_RDWR);
  }
  close(sock);
}
}  // namespace

void ClientCoordinator::tcp_server_task_trampoline(void* arg) {
  static_cast<ClientCoordinator*>(arg)->tcp_server_task();
}

void ClientCoordinator::client_task_trampoline(void* arg) {
  auto* context = static_cast<ClientTaskContext*>(arg);
  ClientCoordinator* self = context->coordinator;
  const int sock = context->sock;
  delete context;
  self->client_task(sock);
  vTaskDelete(nullptr);
}

void ClientCoordinator::tcp_server_task() {
  while (true) {
    const int listen_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_IP);
    if (listen_sock < 0) {
      ESP_LOGE(TAG, "client TCP socket failed errno=%d", errno);
      g_events.addf("error", "network", "client TCP socket failed errno=%d", errno);
      vTaskDelay(pdMS_TO_TICKS(1000));
      continue;
    }

    const int reuse = 1;
    if (setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &reuse,
                   sizeof(reuse)) != 0) {
      ESP_LOGW(TAG, "client TCP SO_REUSEADDR failed errno=%d", errno);
    }

    sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(app_config::kClientTcpPort);
    if (bind(listen_sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        listen(listen_sock, app_config::kClientTcpListenBacklog) != 0) {
      ESP_LOGE(TAG, "client TCP bind/listen failed errno=%d", errno);
      g_events.addf("error", "network", "client TCP bind/listen failed errno=%d", errno);
      close(listen_sock);
      vTaskDelay(pdMS_TO_TICKS(1000));
      continue;
    }

    ESP_LOGI(TAG, "listening TCP %u", app_config::kClientTcpPort);
    g_events.addf("info", "network", "client TCP listening on %u",
                  app_config::kClientTcpPort);

    while (true) {
      sockaddr_in source_addr = {};
      socklen_t addr_len = sizeof(source_addr);
      const int sock =
          accept(listen_sock, reinterpret_cast<sockaddr*>(&source_addr), &addr_len);
      if (sock < 0) {
        ESP_LOGW(TAG, "client TCP accept failed errno=%d; recreating listener", errno);
        g_events.addf("warn", "network", "client TCP accept failed errno=%d", errno);
        break;
      }

      const uint64_t admission_now = now_ms();
      const uint32_t free_heap = esp_get_free_heap_size();
      const uint32_t largest_block =
          heap_caps_get_largest_free_block(MALLOC_CAP_8BIT);
      dtu::ProxyResourceAdmissionDecision admission_decision;
      bool log_admission_rejection = false;
      size_t connected_count = 0;
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      for (const auto& client : clients_) {
        if (client.connected && client.sock >= 0) ++connected_count;
      }
      admission_decision = dtu::proxy_client_socket_admission_decision(
          resource_admission_,
          dtu::proxy_network_transition_active(network_transition_,
                                               admission_now),
          connection_task_count_ > connected_count,
          admission_now, free_heap, largest_block,
          app_config::kResourceAdmissionMinFreeHeapBytes,
          app_config::kResourceAdmissionMinLargestBlockBytes);
      bool task_slot_reserved = false;
      if (admission_decision ==
          dtu::ProxyResourceAdmissionDecision::ALLOW) {
        task_slot_reserved = dtu::proxy_try_reserve_connection_task(
            connection_task_count_, app_config::kMaxConnectionTasks);
        if (task_slot_reserved) {
          dtu::proxy_note_client_admitted(
              resource_admission_, admission_now,
              app_config::kClientAdmissionStaggerMs);
        }
      } else if (last_resource_admission_log_ms_ == 0 ||
                 admission_now - last_resource_admission_log_ms_ >=
                     app_config::kResourceAdmissionLogIntervalMs) {
        last_resource_admission_log_ms_ = admission_now;
        log_admission_rejection = true;
      }
      xSemaphoreGive(sem(mutex_));
      if (admission_decision !=
          dtu::ProxyResourceAdmissionDecision::ALLOW) {
        if (log_admission_rejection) {
          g_events.addf(
              "info", "network",
              "deferred client TCP admission: %s free=%u largest=%u",
              dtu::proxy_resource_admission_name(admission_decision),
              static_cast<unsigned>(free_heap),
              static_cast<unsigned>(largest_block));
        }
        close_rejected_client_socket(sock);
        continue;
      }
      if (!task_slot_reserved) {
        g_events.add("warn", "network",
                     "rejected TCP connection: connection task limit reached");
        close_rejected_client_socket(sock);
        continue;
      }

      timeval timeout = {};
      timeout.tv_sec = 1;
      timeout.tv_usec = 0;
      const bool recv_timeout_ok =
          setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0;
      timeout.tv_sec = 0;
      timeout.tv_usec = 250000;
      const bool send_timeout_ok =
          setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0;
      if (!recv_timeout_ok || !send_timeout_ok) {
        g_events.addf("warn", "network", "client socket timeout setup failed errno=%d", errno);
        close_rejected_client_socket(sock);
        xSemaphoreTake(sem(mutex_), portMAX_DELAY);
        dtu::proxy_release_connection_task(connection_task_count_);
        xSemaphoreGive(sem(mutex_));
        continue;
      }
      const int tcp_no_delay = 1;
      if (setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &tcp_no_delay,
                     sizeof(tcp_no_delay)) != 0) {
        g_events.addf("warn", "network",
                      "client socket TCP_NODELAY setup failed errno=%d; continuing",
                      errno);
      }

      auto* context = new (std::nothrow) ClientTaskContext{
          this, sock};
      if (context == nullptr) {
        uint8_t active_tasks = 0;
        size_t resync_depth = 0;
        close_rejected_client_socket(sock);
        xSemaphoreTake(sem(mutex_), portMAX_DELAY);
        dtu::proxy_release_connection_task(connection_task_count_);
        active_tasks = connection_task_count_;
        resync_depth = resync_queue_.size();
        xSemaphoreGive(sem(mutex_));
        g_events.addf(
            "error", "network",
            "client task context allocation failed free=%u largest=%u conn_tasks=%u resync_queue=%u",
            static_cast<unsigned>(esp_get_free_heap_size()),
            static_cast<unsigned>(
                heap_caps_get_largest_free_block(MALLOC_CAP_8BIT)),
            static_cast<unsigned>(active_tasks),
            static_cast<unsigned>(resync_depth));
        continue;
      }
      if (xTaskCreate(&ClientCoordinator::client_task_trampoline, "client_conn",
                      app_config::kConnectionTaskStackBytes, context, 5,
                      nullptr) != pdPASS) {
        uint8_t active_tasks = 0;
        size_t resync_depth = 0;
        delete context;
        close_rejected_client_socket(sock);
        xSemaphoreTake(sem(mutex_), portMAX_DELAY);
        dtu::proxy_release_connection_task(connection_task_count_);
        active_tasks = connection_task_count_;
        resync_depth = resync_queue_.size();
        xSemaphoreGive(sem(mutex_));
        g_events.addf(
            "error", "network",
            "client connection task creation failed free=%u largest=%u conn_tasks=%u resync_queue=%u",
            static_cast<unsigned>(esp_get_free_heap_size()),
            static_cast<unsigned>(
                heap_caps_get_largest_free_block(MALLOC_CAP_8BIT)),
            static_cast<unsigned>(active_tasks),
            static_cast<unsigned>(resync_depth));
      }
    }

    close(listen_sock);
    vTaskDelay(pdMS_TO_TICKS(1000));
  }
}

void ClientCoordinator::client_task(int sock) {
  dtu::StreamDecoder decoder(dtu::kControlProtocolMaxPayloadLength);
  uint8_t buffer[512];
  const uint64_t accepted_ms = now_ms();
  bool registered = false;
  bool rejected = false;
  dtu::ProxySocketCloseReason close_reason =
      dtu::ProxySocketCloseReason::NONE;
  int32_t close_error = 0;
  while (true) {
    const uint64_t loop_now_ms = now_ms();
    if (!registered &&
        dtu::proxy_hello_deadline_expired(accepted_ms, loop_now_ms)) {
      g_events.add("warn", "client", "pre-HELLO connection timed out");
      break;
    }
    const int got = recv(sock, buffer, sizeof(buffer), 0);
    if (got < 0 && dtu::socket_receive_retry_allowed(errno)) {
      if (errno != EAGAIN && errno != EWOULDBLOCK) {
        vTaskDelay(pdMS_TO_TICKS(dtu::kControlSocketReceiveRetryDelayMs));
      }
      continue;
    }
    if (got == 0) {
      close_reason = dtu::ProxySocketCloseReason::PEER_CLOSED;
      break;
    }
    if (got < 0) {
      close_reason = dtu::ProxySocketCloseReason::RECEIVE_ERROR;
      close_error = errno;
      break;
    }
    dtu::Message msg;
    dtu::DecodeStatus status = decoder.push(buffer, got, msg);
    while (status == dtu::DecodeStatus::OK) {
      const dtu::ProxyHandshakeDecision decision =
          dtu::proxy_handshake_decision(registered, msg.header.type);
      if (decision != dtu::ProxyHandshakeDecision::ACCEPT) {
        g_events.add("warn", "client",
                     decision == dtu::ProxyHandshakeDecision::REJECT_DUPLICATE_HELLO
                         ? "duplicate HELLO rejected"
                         : "non-HELLO message rejected before registration");
        rejected = true;
        if (registered) {
          close_reason = dtu::ProxySocketCloseReason::PROTOCOL_REJECTED;
        }
        break;
      }
      if (!registered) {
        registered = register_hello(sock, msg);
        if (!registered) {
          rejected = true;
          break;
        }
      } else {
        handle_message(sock, msg);
      }
      status = decoder.push(nullptr, 0, msg);
    }
    if (rejected) break;
    if (!registered && status != dtu::DecodeStatus::NEED_MORE) {
      g_events.addf("warn", "client", "malformed pre-HELLO frame rejected status=%u",
                    static_cast<unsigned>(status));
      break;
    }
  }
  if (registered) mark_socket_closed(sock, close_reason, close_error);
  if (rejected || !registered) {
    close_rejected_client_socket(sock);
  } else {
    shutdown(sock, SHUT_RDWR);
    close(sock);
  }
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  dtu::proxy_release_connection_task(connection_task_count_);
  xSemaphoreGive(sem(mutex_));
}

bool ClientCoordinator::register_hello(int sock,
                                       const dtu::Message& msg) {
  char gateway_id[16] = {};
  if (!dtu::proxy_parse_hello_gateway_id(msg.payload.data(), msg.payload.size(),
                                         gateway_id)) {
    ESP_LOGW(TAG, "reject client with malformed gateway id");
    g_events.add("warn", "client", "rejected malformed gateway id");
    return false;
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  int duplicate_sock = -1;
  const int index = find_or_assign_slot_locked(sock, gateway_id, duplicate_sock);
  uint64_t generation = cache_generation_;
  uint64_t connection_epoch = 0;
  bool defer_resync = false;
  uint64_t retry_in_ms = 0;
  if (index >= 0) {
    dtu::proxy_start_client_resync(clients_[index], sock, gateway_id, now_ms());
    counter_origins_[index].observe(gateway_id, clients_[index]);
    if (clients_[index].transaction_quarantine.failure_streak == 0) {
      clear_client_quarantine_locked(clients_[index]);
    }
    defer_resync = dtu::proxy_defer_resync_during_probation(
        clients_[index], commit_recovery_,
        dtu::proxy_master_transaction_failure_retryable(
            clients_[index].quarantine_reason),
        now_ms());
    if (defer_resync) {
      clients_[index].resyncing = false;
      clients_[index].role = dtu::ClientRole::SLAVE;
      retry_in_ms = dtu::proxy_transaction_quarantine_remaining_ms(
          clients_[index].transaction_quarantine, now_ms());
      elect_master_locked();
    }
    clients_[index].reported_proxy_watchdog_ms =
        dtu::kProxyWatchdogTimeoutMs;
    ++next_connection_epoch_;
    if (next_connection_epoch_ == 0) ++next_connection_epoch_;
    clients_[index].connection_epoch = next_connection_epoch_;
    connection_epoch = clients_[index].connection_epoch;
  }
  xSemaphoreGive(sem(mutex_));

  if (index >= 0 && duplicate_sock >= 0) {
    shutdown(duplicate_sock, SHUT_RDWR);
    g_events.addf("info", "client", "replaced roaming socket for %s", gateway_id);
  }

  if (index < 0) {
    if (duplicate_sock >= 0) {
      ESP_LOGW(TAG, "reject duplicate connected client %s", gateway_id);
      g_events.addf("warn", "client", "rejected duplicate connected gateway %s", gateway_id);
    } else {
      ESP_LOGW(TAG, "reject client %s: no slot", gateway_id);
    }
    return false;
  }

  if (!send_message(sock, dtu::MessageType::HELLO_ACK, 0, generation,
                    {dtu::kPresenceStatusVersion}, connection_epoch)) {
    ESP_LOGW(TAG, "HELLO_ACK failed for %s", gateway_id);
    mark_socket_closed(sock,
                       dtu::ProxySocketCloseReason::HANDSHAKE_SEND_FAILED);
    return false;
  }

  if (defer_resync) {
    broadcast_roles_snapshot();
    g_events.addf("info", "client",
                  "registered %s as slave; cache resync deferred %llu ms",
                  gateway_id, static_cast<unsigned long long>(retry_in_ms));
    return true;
  }

  bool queued = false;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  if (find_slot_by_connection_locked(sock, connection_epoch) >= 0) {
    queued = resync_queue_.push({sock, connection_epoch});
    if (!queued) {
      mark_client_inactive_locked(clients_[index], false, now_ms());
      elect_master_locked();
    }
  }
  xSemaphoreGive(sem(mutex_));
  if (!queued) {
    ESP_LOGW(TAG, "cache resync queue full for %s", gateway_id);
    g_events.addf("error", "client", "cache resync queue full for %s",
                  gateway_id);
    return false;
  }
  xSemaphoreGive(sem(resync_work_sem_));

  ESP_LOGI(TAG, "registered client %s resync generation=%llu", gateway_id,
           static_cast<unsigned long long>(generation));
  g_events.addf("info", "client", "registered %s for cache resync", gateway_id);
  return true;
}

void ClientCoordinator::mark_socket_closed(
    int sock, dtu::ProxySocketCloseReason reason, int32_t error) {
  char closed_id[16] = {};
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const uint64_t now = now_ms();
  const int index = find_slot_by_sock_locked(sock);
  if (index >= 0) {
    snprintf(closed_id, sizeof(closed_id), "%s", clients_[index].gateway_id);
    begin_master_recovery_locked(clients_[index], now);
    mark_client_inactive_locked(clients_[index], true, now);
  }
  elect_master_locked();
  xSemaphoreGive(sem(mutex_));
  broadcast_roles_snapshot();
  if (closed_id[0]) {
    g_events.addf("warn", "client", "disconnected %s reason=%s errno=%d",
                  closed_id,
                  dtu::proxy_socket_close_reason_name(reason),
                  static_cast<int>(error));
  }
}

void ClientCoordinator::broadcast_roles_snapshot() {
  struct RoleTarget {
    int sock;
    uint64_t connection_epoch;
    dtu::ClientRole role;
  };
  std::vector<RoleTarget> roles;
  uint64_t generation = 0;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  generation = cache_generation_;
  for (const auto& client : clients_) {
    if (client.connected && client.sock >= 0) {
      roles.push_back({client.sock, client.connection_epoch,
                       client.resyncing ? dtu::ClientRole::SLAVE
                                        : client.role});
    }
  }
  xSemaphoreGive(sem(mutex_));

  for (const auto& role : roles) {
    send_message(role.sock, dtu::MessageType::ROLE_SET, 0, generation,
                 dtu::make_role_payload(role.role), role.connection_epoch);
  }
}

bool ClientCoordinator::send_message(int sock, dtu::MessageType type,
                                     uint64_t sequence, uint64_t generation,
                                     const std::vector<uint8_t>& payload,
                                     uint64_t expected_connection_epoch) {
  dtu::Message msg;
  msg.header.type = type;
  msg.header.session_id = session_id_;
  msg.header.sequence_number = sequence;
  msg.header.cache_generation = generation;
  msg.payload = payload;
  std::vector<uint8_t> frame = dtu::encode_message(msg);

  void* send_mutex = nullptr;
  int diagnostic_slot = -1;
  uint64_t diagnostic_connection_epoch = 0;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const int slot = find_slot_by_sock_locked(sock);
  if (slot >= 0 &&
      (expected_connection_epoch == 0 ||
       clients_[slot].connection_epoch == expected_connection_epoch)) {
    send_mutex = clients_[slot].send_mutex;
    if (type == dtu::MessageType::PREPARE_CACHE) {
      diagnostic_slot = slot;
      diagnostic_connection_epoch = clients_[slot].connection_epoch;
    }
  }
  xSemaphoreGive(sem(mutex_));
  auto record_prepare_send = [&](bool success) {
    if (diagnostic_slot < 0) return;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    auto& client = clients_[diagnostic_slot];
    if (client.connection_epoch == diagnostic_connection_epoch) {
      dtu::proxy_diag_note_prepare_send(client.cache_protocol_diagnostics,
                                        sequence, generation, now_ms(),
                                        success);
    }
    xSemaphoreGive(sem(mutex_));
  };
  if (send_mutex == nullptr) {
    record_prepare_send(false);
    return false;
  }

  xSemaphoreTake(sem(send_mutex), portMAX_DELAY);
  size_t sent_total = 0;
  bool ok = true;
  const uint64_t send_started_ms = now_ms();
  while (sent_total < frame.size()) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const int current_slot = find_slot_by_sock_locked(sock);
    const bool still_owner =
        current_slot >= 0 && clients_[current_slot].sock == sock &&
        (expected_connection_epoch == 0 ||
         clients_[current_slot].connection_epoch == expected_connection_epoch);
    xSemaphoreGive(sem(mutex_));
    if (!still_owner) {
      ok = false;
      break;
    }
    const int sent = send(sock, frame.data() + sent_total,
                          frame.size() - sent_total, 0);
    if (sent < 0) {
      const int current_error = errno != 0 ? errno : EIO;
      const uint64_t elapsed_ms = now_ms() - send_started_ms;
      if (dtu::socket_send_retry_allowed(
              current_error,
              static_cast<uint32_t>(std::min<uint64_t>(elapsed_ms,
                                                       UINT32_MAX)))) {
        vTaskDelay(pdMS_TO_TICKS(dtu::kControlSocketSendRetryDelayMs));
        continue;
      }
      ok = false;
      break;
    }
    if (sent == 0) {
      ok = false;
      break;
    }
    sent_total += size_t(sent);
  }
  xSemaphoreGive(sem(send_mutex));
  record_prepare_send(ok);
  if (ok) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const int current_slot = find_slot_by_sock_locked(sock);
    if (current_slot >= 0 &&
        (expected_connection_epoch == 0 ||
         clients_[current_slot].connection_epoch == expected_connection_epoch)) {
      clients_[current_slot].last_proxy_tx_ms = now_ms();
    }
    xSemaphoreGive(sem(mutex_));
  }
  return ok;
}

int ClientCoordinator::find_slot_by_sock_locked(int sock) const {
  return dtu::proxy_find_slot_by_sock(clients_, sock);
}

int ClientCoordinator::find_slot_by_connection_locked(
    int sock, uint64_t connection_epoch) const {
  const int index = find_slot_by_sock_locked(sock);
  return index >= 0 && clients_[index].connection_epoch == connection_epoch
             ? index
             : -1;
}

int ClientCoordinator::find_or_assign_slot_locked(int sock, const char* gateway_id,
                                                  int& duplicate_sock) {
  return dtu::proxy_find_or_assign_slot(clients_, sock, gateway_id, now_ms(),
                                        duplicate_sock);
}

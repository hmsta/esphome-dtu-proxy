#include "coordinator_internal.hpp"

using namespace coordinator_detail;

namespace {
bool is_ignored_old_source_request(const dtu::ModbusRequest& request) {
  return (request.start_register == 0x2012 && request.register_count == 36) ||
         (request.start_register == 0x101e && request.register_count == 32);
}

bool should_learn_master_request(const dtu::ModbusRequest& request,
                                 uint8_t configured_meter_slave_id) {
  if (request.slave_id != configured_meter_slave_id ||
      request.function != dtu::kReadHoldingRegisters) {
    return false;
  }
  if (request.register_count == 0 || is_ignored_old_source_request(request)) {
    return false;
  }
  return size_t(3 + request.register_count * 2 + 2) <= dtu::kMaxModbusFrameLength;
}
}  // namespace

void ClientCoordinator::handle_message(int sock, const dtu::Message& msg) {
  bool session_ok = false;
  char ignored_ready_gateway[16] = {};
  dtu::ReadyDiagnosticResult ignored_ready_result =
      dtu::ReadyDiagnosticResult::NONE;
  const uint64_t received_ms = now_ms();
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  int index = dtu::proxy_accept_session_message(clients_, sock,
                                                msg.header.session_id,
                                                session_id_, received_ms,
                                                session_ok);
  if (index >= 0 && !session_ok &&
      msg.header.type == dtu::MessageType::READY) {
    auto& client = clients_[index];
    dtu::proxy_diag_note_ready(
        client.cache_protocol_diagnostics, msg.header.sequence_number,
        msg.header.cache_generation, received_ms,
        dtu::ReadyDiagnosticResult::WRONG_SESSION, 0);
    snprintf(ignored_ready_gateway, sizeof(ignored_ready_gateway), "%s",
             client.gateway_id);
    ignored_ready_result = dtu::ReadyDiagnosticResult::WRONG_SESSION;
  }
  xSemaphoreGive(sem(mutex_));
  if (index < 0) return;
  if (!session_ok) {
    ESP_LOGW(TAG, "ignore client message with wrong session");
    if (ignored_ready_gateway[0]) {
      g_events.addf(
          "warn", "cache", "ignored READY %s seq=%llu gen=%llu: %s",
          ignored_ready_gateway,
          static_cast<unsigned long long>(msg.header.sequence_number),
          static_cast<unsigned long long>(msg.header.cache_generation),
          dtu::ready_diagnostic_result_name(ignored_ready_result));
    }
    return;
  }

  if (msg.header.type == dtu::MessageType::READY) {
    char gateway_id[16] = {};
    dtu::ReadyDiagnosticResult result =
        dtu::ReadyDiagnosticResult::NO_PENDING_TRANSACTION;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      auto& client = clients_[index];
      if (client.pending_sequence == 0 || client.pending_generation == 0) {
        result = dtu::ReadyDiagnosticResult::NO_PENDING_TRANSACTION;
      } else if (client.pending_sequence != msg.header.sequence_number) {
        result = dtu::ReadyDiagnosticResult::SEQUENCE_MISMATCH;
      } else if (client.pending_generation != msg.header.cache_generation) {
        result = dtu::ReadyDiagnosticResult::GENERATION_MISMATCH;
      } else if (client.ready) {
        result = dtu::ReadyDiagnosticResult::DUPLICATE;
      } else {
        result = dtu::ReadyDiagnosticResult::ACCEPTED;
      }
      dtu::proxy_mark_ready(client, msg.header.sequence_number,
                            msg.header.cache_generation);
      const auto& diag = client.cache_protocol_diagnostics;
      const uint32_t latency_ms =
          diag.last_prepare_sequence == msg.header.sequence_number &&
                  diag.last_prepare_generation ==
                      msg.header.cache_generation &&
                  diag.last_prepare_send_ms > 0 &&
                  received_ms >= diag.last_prepare_send_ms
              ? static_cast<uint32_t>(std::min<uint64_t>(
                    received_ms - diag.last_prepare_send_ms, UINT32_MAX))
              : 0;
      dtu::proxy_diag_note_ready(client.cache_protocol_diagnostics,
                                 msg.header.sequence_number,
                                 msg.header.cache_generation, received_ms,
                                 result, latency_ms);
      snprintf(gateway_id, sizeof(gateway_id), "%s", client.gateway_id);
    }
    xSemaphoreGive(sem(mutex_));
    if (gateway_id[0] && result != dtu::ReadyDiagnosticResult::ACCEPTED &&
        result != dtu::ReadyDiagnosticResult::DUPLICATE) {
      g_events.addf("warn", "cache",
                    "ignored READY %s seq=%llu gen=%llu: %s", gateway_id,
                    static_cast<unsigned long long>(msg.header.sequence_number),
                    static_cast<unsigned long long>(
                        msg.header.cache_generation),
                    dtu::ready_diagnostic_result_name(result));
    }
  } else if (msg.header.type == dtu::MessageType::PREPARE_REJECT) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      dtu::proxy_mark_transaction_reject(clients_[index], msg.header.sequence_number,
                                         msg.header.cache_generation);
    }
    xSemaphoreGive(sem(mutex_));
  } else if (msg.header.type == dtu::MessageType::COMMIT_ACK) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      dtu::proxy_mark_commit_ack(clients_[index], msg.header.sequence_number,
                                 msg.header.cache_generation);
    }
    xSemaphoreGive(sem(mutex_));
  } else if (msg.header.type == dtu::MessageType::COMMIT_REJECT) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      dtu::proxy_mark_transaction_reject(clients_[index], msg.header.sequence_number,
                                         msg.header.cache_generation);
    }
    xSemaphoreGive(sem(mutex_));
  } else if (msg.header.type == dtu::MessageType::LOCAL_REQUEST_REPORT) {
    dtu::ModbusRequest parsed;
    if (dtu::parse_request_any_slave(msg.payload.data(), msg.payload.size(),
                                     parsed) ==
        dtu::ModbusStatus::OK) {
      const uint8_t configured_meter_slave_id =
          meter_address_;
      const bool learnable =
          should_learn_master_request(parsed, configured_meter_slave_id);
      char gateway_id[16] = {};
      dtu::ClientRole role = dtu::ClientRole::UNKNOWN;
      bool dtu_restored = false;
      bool dtu_confirmed = false;
      bool roles_changed = false;
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      index = find_slot_by_sock_locked(sock);
      if (index >= 0) {
        const bool was_confirmed = clients_[index].master_dtu_confirmed;
        dtu_restored = dtu::proxy_note_local_request(
            clients_[index], received_ms, app_config::kClientLivenessTimeoutMs);
        dtu_confirmed = clients_[index].role == dtu::ClientRole::MASTER &&
                        !was_confirmed;
        if (dtu_restored || dtu_confirmed) {
          roles_changed = elect_master_locked();
        }
        if (clients_[index].role == dtu::ClientRole::MASTER &&
            msg.payload.size() == dtu::kModbusRequestLength &&
            learnable) {
          bool known = false;
          for (uint8_t i = 0; i < learned_master_request_count_; ++i) {
            if (std::memcmp(learned_master_requests_[i], msg.payload.data(),
                            dtu::kModbusRequestLength) == 0) {
              known = true;
              break;
            }
          }
          if (!known && learned_master_request_count_ < app_config::kMaxLearnedMasterRequests) {
            std::memcpy(learned_master_requests_[learned_master_request_count_],
                        msg.payload.data(), dtu::kModbusRequestLength);
            ++learned_master_request_count_;
          }
          std::memcpy(active_master_request_, msg.payload.data(),
                      dtu::kModbusRequestLength);
          active_master_request_len_ = dtu::kModbusRequestLength;
        } else if (clients_[index].role == dtu::ClientRole::SLAVE) {
          ++clients_[index].master_attempts;
        }
        role = clients_[index].role;
        snprintf(gateway_id, sizeof(gateway_id), "%s", clients_[index].gateway_id);
      }
      xSemaphoreGive(sem(mutex_));
      if (roles_changed) broadcast_roles_snapshot();
      if (dtu_confirmed) {
        g_events.addf("info", "client", "master %s local DTU confirmed",
                      gateway_id);
      } else if (dtu_restored) {
        g_events.addf("info", "client", "local DTU activity restored on %s",
                      gateway_id);
      }
      if (role == dtu::ClientRole::SLAVE) {
        g_events.addf("warn", "client", "slave %s attempted request 0x%04x/%u",
                      gateway_id, parsed.start_register, parsed.register_count);
      } else if (role == dtu::ClientRole::MASTER && !learnable) {
        g_events.addf("info", "client",
                      "master reported unsupported request slave=%u 0x%04x/%u",
                      static_cast<unsigned>(parsed.slave_id),
                      parsed.start_register, parsed.register_count);
      }
    }
  } else if (msg.header.type == dtu::MessageType::STATUS) {
    int8_t connected_rssi = 0;
    int8_t scan_rssi[3] = {};
    uint8_t scan_count = 0;
    uint32_t reported_watchdog_ms = 0;
    uint8_t status_version = 0;
    bool slave_present = false;
    const bool has_wifi = dtu::parse_wifi_status_payload(
        msg.payload, connected_rssi, scan_rssi, scan_count,
        &reported_watchdog_ms, &status_version, &slave_present);
    bool send_heartbeat = false;
    dtu::ClientRole heartbeat_role = dtu::ClientRole::UNKNOWN;
    uint64_t heartbeat_generation = 0;
    uint64_t heartbeat_connection_epoch = 0;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      clients_[index].healthy = true;
      if (clients_[index].pending_generation != 0 &&
          msg.header.cache_generation == clients_[index].pending_generation) {
        dtu::proxy_mark_commit_ack(clients_[index],
                                   clients_[index].pending_sequence,
                                   clients_[index].pending_generation);
      } else if (!clients_[index].resyncing && !clients_[index].quarantined &&
                 cache_generation_ != 0 &&
                 msg.header.cache_generation == cache_generation_) {
        clients_[index].cache_synchronized = true;
        clients_[index].committed_generation = msg.header.cache_generation;
      }
      heartbeat_role = clients_[index].resyncing ? dtu::ClientRole::SLAVE
                                                 : clients_[index].role;
      heartbeat_generation = cache_generation_;
      heartbeat_connection_epoch = clients_[index].connection_epoch;
      send_heartbeat = true;
      if (has_wifi) {
        if (status_version == dtu::kPresenceStatusVersion) {
          dtu::proxy_note_slave_presence(clients_[index], slave_present, received_ms,
                                         app_config::kClientLivenessTimeoutMs);
        }
        if (reported_watchdog_ms != 0) {
          clients_[index].reported_proxy_watchdog_ms =
              clamp_u32(reported_watchdog_ms, 3000, 60000);
        }
        clients_[index].wifi_report_valid = true;
        clients_[index].wifi_connected_rssi = connected_rssi;
      }
    }
    xSemaphoreGive(sem(mutex_));
    if (send_heartbeat) {
      send_message(sock, dtu::MessageType::ROLE_SET, 0, heartbeat_generation,
                   dtu::make_role_payload(heartbeat_role), heartbeat_connection_epoch);
    }
  } else if (msg.header.type == dtu::MessageType::WIFI_ROAMING_START) {
    uint16_t grace_seconds = 0;
    if (!dtu::parse_wifi_roaming_start_payload(msg.payload, grace_seconds)) return;
    grace_seconds = static_cast<uint16_t>(clamp_u32(grace_seconds, 5, 60));
    char gateway_id[16] = {};
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      dtu::proxy_start_roaming_grace(clients_[index], now_ms(),
                                     uint64_t(grace_seconds) * 1000ULL);
      snprintf(gateway_id, sizeof(gateway_id), "%s", clients_[index].gateway_id);
    }
    xSemaphoreGive(sem(mutex_));
    if (gateway_id[0]) {
      g_events.addf("info", "client", "%s planned wifi roam grace %us",
                    gateway_id, static_cast<unsigned>(grace_seconds));
    }
  } else if (msg.header.type == dtu::MessageType::WIFI_SCAN_REQUEST) {
    if (!msg.payload.empty() || msg.header.sequence_number == 0) return;
    bool resend_grant = false;
    bool defer_scan = false;
    bool queued_scan = false;
    uint64_t grant_connection_epoch = 0;
    char gateway_id[16] = {};
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      auto& client = clients_[index];
      if (client.wifi_scan_active) {
        resend_grant =
            client.wifi_scan_sequence == msg.header.sequence_number;
        defer_scan = !resend_grant;
      } else if (client.wifi_scan_requested &&
                 client.wifi_scan_sequence == msg.header.sequence_number) {
        queued_scan = true;
      } else if (dtu::proxy_client_scan_request_blocked(
                     clients_, cache_io_active_locked(),
                     dtu::proxy_network_transition_active(network_transition_,
                                                          now_ms()),
                     commit_recovery_)) {
        defer_scan = true;
      } else {
        client.wifi_scan_requested = true;
        client.wifi_scan_sequence = msg.header.sequence_number;
        client.wifi_scan_deadline_ms =
            now_ms() + app_config::kClientScanRequestTimeoutMs;
        queued_scan = true;
      }
      grant_connection_epoch = client.connection_epoch;
      snprintf(gateway_id, sizeof(gateway_id), "%s", client.gateway_id);
    }
    xSemaphoreGive(sem(mutex_));
    if (resend_grant) {
      send_message(sock, dtu::MessageType::WIFI_SCAN_GRANTED,
                   msg.header.sequence_number, 0, {}, grant_connection_epoch);
    } else if (defer_scan) {
      send_message(sock, dtu::MessageType::WIFI_SCAN_DEFERRED,
                   msg.header.sequence_number, 0, {}, grant_connection_epoch);
    } else if (queued_scan && gateway_id[0]) {
      g_events.addf("info", "network", "Wi-Fi scan requested by %s",
                    gateway_id);
    }
  } else if (msg.header.type == dtu::MessageType::WIFI_SCAN_COMPLETE) {
    if (!msg.payload.empty() || msg.header.sequence_number == 0) return;
    char gateway_id[16] = {};
    bool completed = false;
    bool resync_queued = false;
    bool close_client = false;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    index = find_slot_by_sock_locked(sock);
    if (index >= 0) {
      completed = dtu::proxy_complete_client_scan(
          clients_[index], msg.header.sequence_number, now_ms());
      if (completed) {
        snprintf(gateway_id, sizeof(gateway_id), "%s",
                 clients_[index].gateway_id);
        if (!clients_[index].cache_synchronized) {
          if (clients_[index].committed_generation == cache_generation_) {
            clients_[index].cache_synchronized = true;
          } else {
            resync_queued = queue_client_resync_locked(clients_[index]);
            close_client = !resync_queued;
            if (close_client) {
              snprintf(clients_[index].quarantine_reason,
                       sizeof(clients_[index].quarantine_reason), "%s",
                       "scan resync queue full");
              clients_[index].quarantined = true;
              mark_client_inactive_locked(clients_[index], false, now_ms());
            }
          }
        }
      }
    }
    xSemaphoreGive(sem(mutex_));
    if (completed) {
      g_events.addf("info", "network", "Wi-Fi scan completed by %s",
                    gateway_id);
      if (resync_queued) {
        g_events.addf("info", "client",
                      "registered %s for post-scan cache resync", gateway_id);
      }
      if (close_client) shutdown(sock, SHUT_RDWR);
    }
  }
}

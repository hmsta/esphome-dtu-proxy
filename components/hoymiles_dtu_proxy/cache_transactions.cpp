#include "coordinator_internal.hpp"
#include "dtu_meter_data.hpp"

using namespace coordinator_detail;

dtu::ProxyWaitStatus ClientCoordinator::run_commit_phase(
    dtu::ProxyTransactionTarget* targets, size_t target_count,
    uint64_t sequence, uint64_t generation, uint32_t timeout_ms,
    uint32_t attempts) {
  dtu::ProxyWaitStatus status = dtu::ProxyWaitStatus::WAITING;
  for (uint32_t attempt = 0; attempt < attempts; ++attempt) {
    for (size_t i = 0; i < target_count; ++i) {
      send_message(targets[i].sock, dtu::MessageType::COMMIT_CACHE, sequence,
                   generation, {}, targets[i].connection_epoch);
    }

    const int64_t deadline_us =
        esp_timer_get_time() + int64_t(timeout_ms) * 1000;
    while (esp_timer_get_time() < deadline_us) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      status = dtu::proxy_commit_wait_status(clients_, targets, target_count);
      xSemaphoreGive(sem(mutex_));
      if (status != dtu::ProxyWaitStatus::WAITING) break;
      vTaskDelay(pdMS_TO_TICKS(10));
    }
    if (status == dtu::ProxyWaitStatus::WAITING) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      status = dtu::proxy_commit_wait_status(clients_, targets, target_count);
      xSemaphoreGive(sem(mutex_));
    }
    if (status != dtu::ProxyWaitStatus::WAITING) break;
    if (attempt + 1 < attempts) {
      ESP_LOGW(TAG, "commit retry seq=%llu attempt=%u/%u",
               static_cast<unsigned long long>(sequence),
               static_cast<unsigned>(attempt + 2),
               static_cast<unsigned>(attempts));
    }
  }
  return status;
}

bool ClientCoordinator::commit_meter_sample(const dtu::ModbusRequest& parsed_request,
                                            const uint8_t* request,
                                            uint16_t request_len,
                                            const uint8_t* response,
                                            uint16_t response_len,
                                            uint64_t now_ms_value,
                                             bool is_static,
                                             uint32_t validity_ms) {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const uint64_t now = now_ms();
  if (!is_static &&
      !dynamic_publish_cadence_.due(parsed_request, now,
                                    app_config::kCachePublishIntervalMs)) {
    xSemaphoreGive(sem(mutex_));
    return true;
  }
  const bool transition_timed_out =
      dtu::proxy_expire_network_transition(network_transition_, now);
  const size_t expired_roaming = expire_roaming_grace_locked(now);
  if (dtu::proxy_network_transition_active(network_transition_, now)) {
    if (expired_roaming > 0) elect_master_locked();
    const bool should_log = last_network_transition_freeze_log_ms_ == 0 ||
                            now - last_network_transition_freeze_log_ms_ >= 10000;
    if (should_log) last_network_transition_freeze_log_ms_ = now;
    xSemaphoreGive(sem(mutex_));
    if (expired_roaming > 0) broadcast_roles_snapshot();
    if (should_log) {
      g_events.add("info", "cache", "freeze cache commit during proxy network transition");
    }
    return false;
  }
  if (commit_recovery_.active) {
    const bool roles_changed = elect_master_locked();
    if (commit_recovery_.active) {
      const bool should_log = last_commit_recovery_freeze_log_ms_ == 0 ||
                              now - last_commit_recovery_freeze_log_ms_ >= 10000;
      if (should_log) last_commit_recovery_freeze_log_ms_ = now;
      xSemaphoreGive(sem(mutex_));
      if (roles_changed) broadcast_roles_snapshot();
      if (should_log) {
        g_events.add("info", "cache",
                     "freeze cache commit during commit recovery");
      }
      return false;
    }
  }
  std::vector<int> expired_sockets;
  expire_client_liveness_locked(now, expired_sockets);

  if (transition_timed_out) {
    g_events.add("warn", "network", "proxy network transition grace expired");
  }

  const dtu::ProxyCommitGateResult gate = dtu::proxy_cache_commit_gate(clients_, now);
  if (gate.gate != dtu::ProxyCommitGate::READY) {
    const bool should_log =
        last_roaming_freeze_log_ms_ == 0 || now - last_roaming_freeze_log_ms_ >= 10000;
    if (should_log) last_roaming_freeze_log_ms_ = now;
    xSemaphoreGive(sem(mutex_));
    for (int sock : expired_sockets) shutdown(sock, SHUT_RDWR);
    if (should_log) {
      if (gate.gate == dtu::ProxyCommitGate::FREEZE_CLIENT_SCAN) {
        g_events.addf("info", "cache", "freeze cache commit while client %s scans",
                      gate.gateway_id);
      } else if (gate.gate == dtu::ProxyCommitGate::FREEZE_ROAMING_CLIENT) {
        g_events.addf("info", "cache",
                      "freeze cache commit while roaming client %s is connected or master",
                      gate.gateway_id);
      } else {
        g_events.addf("info", "cache", "freeze cache commit while client %s resyncs",
                      gate.gateway_id);
      }
    }
    return false;
  }

  elect_master_locked();
  const uint64_t seq = ++sequence_number_;
  const uint64_t generation = cache_generation_ + 1;
  const uint32_t transaction_timeout_ms = app_config::kCacheTransactionPhaseTimeoutMs;
  const uint32_t transaction_attempts = app_config::kCacheTransactionAttempts;
  char transaction_master[16] = {};
  for (const auto& client : clients_) {
    if (client.role == dtu::ClientRole::MASTER && client.gateway_id[0]) {
      snprintf(transaction_master, sizeof(transaction_master), "%s",
               client.gateway_id);
      break;
    }
  }
  if (!is_static) dynamic_publish_cadence_.mark(parsed_request, now);
  dtu::ProxyTransactionTarget targets[app_config::kMaxClients] = {};
  const size_t target_count =
      dtu::proxy_begin_cache_transaction(clients_, seq, generation, targets);
  cache_transaction_active_ = true;
  xSemaphoreGive(sem(mutex_));

  for (int sock : expired_sockets) shutdown(sock, SHUT_RDWR);
  broadcast_roles_snapshot();

  if (target_count == 0) {
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    cache_generation_ = generation;
    cache_.put(parsed_request, request, request_len, response, response_len,
               cache_generation_, now_ms_value, is_static, validity_ms);
    cache_transaction_active_ = false;
    xSemaphoreGive(sem(mutex_));
    if (is_static) {
      g_events.addf("info", "cache", "stored static 0x%04x/%u locally; no clients",
                    parsed_request.start_register, parsed_request.register_count);
    }
    return true;
  }

  const std::vector<uint8_t> payload = dtu::make_cache_payload(
      request, request_len, response, response_len, is_static, validity_ms);
  dtu::ProxyWaitStatus prepare_status = dtu::ProxyWaitStatus::WAITING;
  bool prepare_sent[app_config::kMaxClients] = {};
  for (uint32_t attempt = 0; attempt < transaction_attempts; ++attempt) {
    for (size_t i = 0; i < target_count; ++i) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      const bool needs_send = dtu::proxy_prepare_target_needs_send(
          clients_[targets[i].index], targets[i]);
      xSemaphoreGive(sem(mutex_));
      if (!needs_send) continue;
      prepare_sent[i] =
          send_message(targets[i].sock, dtu::MessageType::PREPARE_CACHE, seq,
                       generation, payload, targets[i].connection_epoch) ||
          prepare_sent[i];
    }

    const int64_t prepare_deadline_us =
        esp_timer_get_time() + int64_t(transaction_timeout_ms) * 1000;
    while (esp_timer_get_time() < prepare_deadline_us) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      prepare_status =
          dtu::proxy_prepare_wait_status(clients_, targets, target_count);
      const bool all_resolved = dtu::proxy_prepare_all_resolved(
          clients_, targets, target_count);
      xSemaphoreGive(sem(mutex_));
      if (prepare_status == dtu::ProxyWaitStatus::COMPLETE ||
          (prepare_status == dtu::ProxyWaitStatus::FAILED && all_resolved)) {
        break;
      }
      vTaskDelay(pdMS_TO_TICKS(10));
    }
    if (prepare_status == dtu::ProxyWaitStatus::WAITING) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      prepare_status =
          dtu::proxy_prepare_wait_status(clients_, targets, target_count);
      xSemaphoreGive(sem(mutex_));
    }
    if (prepare_status != dtu::ProxyWaitStatus::WAITING) break;
    if (attempt + 1 < transaction_attempts) {
      ESP_LOGW(TAG, "prepare retry seq=%llu attempt=%u/%u",
               static_cast<unsigned long long>(seq),
               static_cast<unsigned>(attempt + 2),
               static_cast<unsigned>(transaction_attempts));
    }
  }

  if (prepare_status != dtu::ProxyWaitStatus::COMPLETE) {
    struct PrepareFailureInfo {
      char gateway_id[16] = {};
      const char* reason = nullptr;
      uint64_t sequence = 0;
      uint64_t generation = 0;
      uint32_t quarantine_ms = 0;
      dtu::ProxyCacheProtocolDiagnostics diagnostics;
    } failure_info[app_config::kMaxClients];
    size_t failure_count = 0;
    ESP_LOGW(TAG, "prepare failed seq=%llu", static_cast<unsigned long long>(seq));
    g_events.addf("warn", "cache", "prepare failed for 0x%04x/%u; abort",
                  parsed_request.start_register, parsed_request.register_count);
    bool abort_sent[app_config::kMaxClients] = {};
    for (size_t i = 0; i < target_count; ++i) {
      abort_sent[i] = send_message(
          targets[i].sock, dtu::MessageType::ABORT, seq, generation, {},
          targets[i].connection_epoch);
    }

    int shutdown_sockets[app_config::kMaxClients] = {};
    size_t shutdown_count = 0;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    for (size_t i = 0; i < target_count; ++i) {
      auto& client = clients_[targets[i].index];
      const bool same_connection =
          client.sock == targets[i].sock &&
          client.connection_epoch == targets[i].connection_epoch;
      const char* reason = nullptr;
      if (!same_connection) {
        reason = "connection changed";
      } else if (client.transaction_reject) {
        reason = "PREPARE rejected";
      } else if (!client.connected) {
        reason = "disconnected";
      } else if (!client.healthy) {
        reason = "unhealthy";
      } else if (!prepare_sent[i]) {
        reason = "PREPARE send failed";
      } else if (!client.ready) {
        reason = "missing READY";
      } else if (!abort_sent[i]) {
        reason = "ABORT send failed";
      }
      if (same_connection && !client.ready &&
          !client.transaction_reject) {
        ++client.prepare_timeouts;
      }
      uint32_t quarantine_ms = 0;
      if (same_connection && reason != nullptr) {
        quarantine_ms = quarantine_client_locked(client, reason, now_ms());
        if (!abort_sent[i] && client.ready) {
          client.transaction_reject = true;
        }
        if (targets[i].role == dtu::ClientRole::MASTER) {
          begin_master_recovery_locked(client, now_ms());
        }
      }
      if (reason != nullptr && failure_count < app_config::kMaxClients) {
        snprintf(failure_info[failure_count].gateway_id,
                 sizeof(failure_info[failure_count].gateway_id), "%s",
                 targets[i].gateway_id);
        failure_info[failure_count].reason = reason;
        failure_info[failure_count].sequence = seq;
        failure_info[failure_count].generation = generation;
        failure_info[failure_count].quarantine_ms = quarantine_ms;
        failure_info[failure_count].diagnostics =
            client.cache_protocol_diagnostics;
        ++failure_count;
      }
    }
    if (prepare_status == dtu::ProxyWaitStatus::FAILED) {
      shutdown_count = dtu::proxy_apply_prepare_failure(
          clients_, targets, target_count, now_ms(), shutdown_sockets, app_config::kMaxClients);
      elect_master_locked();
    } else if (prepare_status == dtu::ProxyWaitStatus::WAITING) {
      shutdown_count = dtu::proxy_apply_prepare_timeout(
          clients_, targets, target_count, now_ms(), shutdown_sockets, app_config::kMaxClients);
      elect_master_locked();
    } else {
      dtu::proxy_clear_successful_transaction(clients_, targets, target_count);
    }
    cache_transaction_active_ = false;
    xSemaphoreGive(sem(mutex_));
    for (size_t i = 0; i < shutdown_count; ++i) shutdown(shutdown_sockets[i], SHUT_RDWR);
    if (shutdown_count > 0) broadcast_roles_snapshot();
    for (size_t i = 0; i < failure_count; ++i) {
      g_events.addf("warn", "cache",
                    "prepare client %s: %s; transaction probation %u ms",
                    failure_info[i].gateway_id, failure_info[i].reason,
                    static_cast<unsigned>(failure_info[i].quarantine_ms));
      const auto& diag = failure_info[i].diagnostics;
      g_events.addf(
          "warn", "cache",
          "diag %s seq=%llu gen=%llu sends=%u send_ok=%u ready_rx=%llu last=%llu/%llu %s",
          failure_info[i].gateway_id,
          static_cast<unsigned long long>(failure_info[i].sequence),
          static_cast<unsigned long long>(failure_info[i].generation),
          static_cast<unsigned>(diag.last_prepare_attempt_count),
          diag.last_prepare_send_ok ? 1u : 0u,
          static_cast<unsigned long long>(diag.ready_received_count),
          static_cast<unsigned long long>(diag.last_ready_sequence),
          static_cast<unsigned long long>(diag.last_ready_generation),
          dtu::ready_diagnostic_result_name(diag.last_ready_result));
    }
    if (prepare_status == dtu::ProxyWaitStatus::WAITING) {
      g_events.add("warn", "cache",
                   "prepare timeout after retries; previous generation retained and roles unchanged");
    }
    return false;
  }

  dtu::ProxyTransactionTarget master_targets[1] = {};
  dtu::ProxyTransactionTarget slave_targets[app_config::kMaxClients] = {};
  size_t master_target_count = 0;
  size_t slave_target_count = 0;
  if (!dtu::proxy_partition_transaction_targets(
          targets, target_count, master_targets, 1, master_target_count,
          slave_targets, app_config::kMaxClients, slave_target_count)) {
    for (size_t i = 0; i < target_count; ++i) {
      send_message(targets[i].sock, dtu::MessageType::ABORT, seq, generation,
                   {}, targets[i].connection_epoch);
    }
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    dtu::proxy_clear_successful_transaction(clients_, targets, target_count);
    cache_transaction_active_ = false;
    xSemaphoreGive(sem(mutex_));
    g_events.add("error", "cache",
                 "cache transaction has no unique master; generation retained");
    return false;
  }

  const dtu::ProxyWaitStatus commit_status = run_commit_phase(
      master_targets, master_target_count, seq, generation,
      transaction_timeout_ms, transaction_attempts);

  if (commit_status != dtu::ProxyWaitStatus::COMPLETE) {
    struct CommitFailureInfo {
      char gateway_id[16] = {};
      const char* reason = nullptr;
      uint32_t quarantine_ms = 0;
    } failure_info[app_config::kMaxClients];
    size_t failure_count = 0;
    for (size_t i = 0; i < slave_target_count; ++i) {
      send_message(slave_targets[i].sock, dtu::MessageType::ABORT, seq,
                   generation, {}, slave_targets[i].connection_epoch);
    }
    int shutdown_sockets[app_config::kMaxClients] = {};
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    for (size_t i = 0; i < master_target_count; ++i) {
      auto& client = clients_[master_targets[i].index];
      const char* reason = nullptr;
      if (client.sock != master_targets[i].sock ||
          client.connection_epoch != master_targets[i].connection_epoch) {
        reason = "connection changed";
      } else if (client.transaction_reject) {
        reason = "COMMIT rejected";
      } else if (!client.connected) {
        reason = "disconnected";
      } else if (!client.healthy) {
        reason = "unhealthy";
      } else if (!client.commit_ack) {
        reason = "missing COMMIT_ACK";
      }
      if (client.sock == master_targets[i].sock &&
          client.connection_epoch == master_targets[i].connection_epoch &&
          client.connected &&
          client.healthy && !client.transaction_reject &&
          !client.commit_ack) {
        ++client.commit_timeouts;
      }
      const bool same_connection =
          client.sock == master_targets[i].sock &&
          client.connection_epoch == master_targets[i].connection_epoch;
      uint32_t quarantine_ms = 0;
      if (reason != nullptr && same_connection) {
        quarantine_ms = quarantine_client_locked(client, reason, now_ms());
        begin_master_recovery_locked(client, now_ms());
      }
      if (reason != nullptr && failure_count < app_config::kMaxClients) {
        snprintf(failure_info[failure_count].gateway_id,
                 sizeof(failure_info[failure_count].gateway_id), "%.15s",
                 master_targets[i].gateway_id);
        failure_info[failure_count].reason = reason;
        failure_info[failure_count].quarantine_ms = quarantine_ms;
        ++failure_count;
      }
    }
    last_commit_recovery_freeze_log_ms_ = 0;
    const size_t shutdown_count = dtu::proxy_apply_selective_commit_result(
        clients_, master_targets, master_target_count, now_ms(),
        shutdown_sockets, app_config::kMaxClients);
    dtu::proxy_clear_successful_transaction(clients_, slave_targets,
                                            slave_target_count);
    cache_transaction_active_ = false;
    elect_master_locked();
    xSemaphoreGive(sem(mutex_));
    for (size_t i = 0; i < shutdown_count; ++i) shutdown(shutdown_sockets[i], SHUT_RDWR);
    broadcast_roles_snapshot();
    for (size_t i = 0; i < failure_count; ++i) {
      g_events.addf("warn", "cache",
                    "commit client %s: %s; transaction probation %u ms",
                    failure_info[i].gateway_id, failure_info[i].reason,
                    static_cast<unsigned>(failure_info[i].quarantine_ms));
    }
    g_events.addf("info", "cache",
                  "master recovery guard active for %s",
                  transaction_master[0] ? transaction_master : "unknown master");
    g_events.addf("warn", "cache", "master commit failed for 0x%04x/%u; generation retained",
                   parsed_request.start_register, parsed_request.register_count);
    return false;
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  cache_generation_ = generation;
  cache_.put(parsed_request, request, request_len, response, response_len,
             cache_generation_, now_ms_value, is_static, validity_ms);
  const uint64_t cache_ack_ms = now_ms();
  for (size_t i = 0; i < master_target_count; ++i) {
    auto& client = clients_[master_targets[i].index];
    if (client.sock == master_targets[i].sock &&
        client.connection_epoch == master_targets[i].connection_epoch) {
      client.cache_synchronized = true;
      client.committed_generation = generation;
      client.last_cache_ack_ms = cache_ack_ms;
      clear_client_quarantine_locked(client);
    }
  }
  dtu::proxy_clear_successful_transaction(clients_, master_targets,
                                          master_target_count);
  xSemaphoreGive(sem(mutex_));

  size_t committed_client_count = master_target_count;
  bool roles_changed = false;
  for (size_t i = 0; i < slave_target_count; ++i) {
    const dtu::ProxyWaitStatus slave_status = run_commit_phase(
        &slave_targets[i], 1, seq, generation, transaction_timeout_ms,
        transaction_attempts);
    char failure_reason[32] = {};
    uint32_t quarantine_ms = 0;
    int shutdown_sockets[1] = {};
    size_t shutdown_count = 0;

    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    auto& client = clients_[slave_targets[i].index];
    const bool same_connection =
        client.sock == slave_targets[i].sock &&
        client.connection_epoch == slave_targets[i].connection_epoch;
    if (slave_status == dtu::ProxyWaitStatus::COMPLETE && same_connection) {
      client.cache_synchronized = true;
      client.committed_generation = generation;
      client.last_cache_ack_ms = now_ms();
      clear_client_quarantine_locked(client);
      ++committed_client_count;
    } else {
      const char* reason = "missing COMMIT_ACK";
      if (!same_connection) {
        reason = "connection changed";
      } else if (client.transaction_reject) {
        reason = "COMMIT rejected";
      } else if (!client.connected) {
        reason = "disconnected";
      } else if (!client.healthy) {
        reason = "unhealthy";
      }
      snprintf(failure_reason, sizeof(failure_reason), "%s", reason);
      if (same_connection && client.connected && client.healthy &&
          !client.transaction_reject && !client.commit_ack) {
        ++client.commit_timeouts;
      }
      if (same_connection) {
        quarantine_ms = quarantine_client_locked(client, reason, now_ms());
      }
    }
    shutdown_count = dtu::proxy_apply_selective_commit_result(
        clients_, &slave_targets[i], 1, now_ms(), shutdown_sockets, 1);
    xSemaphoreGive(sem(mutex_));

    for (size_t j = 0; j < shutdown_count; ++j) {
      shutdown(shutdown_sockets[j], SHUT_RDWR);
    }
    if (failure_reason[0]) {
      g_events.addf("warn", "cache",
                    "slave commit client %s: %s; transaction probation %u ms",
                    slave_targets[i].gateway_id, failure_reason,
                    static_cast<unsigned>(quarantine_ms));
    }
  }

  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  cache_transaction_active_ = false;
  roles_changed = elect_master_locked();
  xSemaphoreGive(sem(mutex_));
  if (roles_changed) broadcast_roles_snapshot();

  ESP_LOGI(TAG, "committed cache generation=%llu clients=%u",
           static_cast<unsigned long long>(generation),
           static_cast<unsigned>(committed_client_count));
  if (is_static) {
    g_events.addf("info", "cache", "committed static 0x%04x/%u generation %llu",
                  parsed_request.start_register, parsed_request.register_count,
                  static_cast<unsigned long long>(generation));
  }
  return true;
}

bool ClientCoordinator::get_active_master_request(uint8_t* request,
                                                  uint16_t& request_len) {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  if (learned_master_request_count_ > 0) {
    const uint8_t index = learned_master_request_cursor_ % learned_master_request_count_;
    std::memcpy(request, learned_master_requests_[index], dtu::kModbusRequestLength);
    learned_master_request_cursor_ =
        (learned_master_request_cursor_ + 1) % learned_master_request_count_;
    request_len = dtu::kModbusRequestLength;
  } else {
    request_len = active_master_request_len_;
    std::memcpy(request, active_master_request_, request_len);
  }
  xSemaphoreGive(sem(mutex_));
  return request_len > 0;
}

bool ClientCoordinator::has_cache_entry(const dtu::ModbusRequest& request) const {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const bool found = cache_.find(request) != nullptr;
  xSemaphoreGive(sem(mutex_));
  return found;
}

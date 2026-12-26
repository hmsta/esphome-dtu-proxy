#include "coordinator_internal.hpp"

using namespace coordinator_detail;

void ClientCoordinator::liveness_task_trampoline(void* arg) {
  static_cast<ClientCoordinator*>(arg)->liveness_task();
}

void ClientCoordinator::liveness_task() {
  while (true) {
    std::vector<int> expired_sockets;
    bool roles_changed = false;
    bool transition_timed_out = false;
    char missing_dtu_id[16] = {};
    char probation_released_ids[app_config::kMaxClients][16] = {};
    size_t probation_released_count = 0;
    char resync_queued_ids[app_config::kMaxClients][16] = {};
    size_t resync_queued_count = 0;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const uint64_t now = now_ms();
    transition_timed_out =
        dtu::proxy_expire_network_transition(network_transition_, now);
    const bool transition_active =
        dtu::proxy_network_transition_active(network_transition_, now);
    if (!transition_active) {
      expire_client_liveness_locked(now, expired_sockets);
      for (auto& client : clients_) {
        if (dtu::proxy_check_master_dtu(
                client, now, dtu::kMasterDtuProbeTimeoutMs,
                dtu::kMasterDtuActivityTimeoutMs) ==
            dtu::ProxyMasterDtuCheck::MISSING) {
          snprintf(missing_dtu_id, sizeof(missing_dtu_id), "%s",
                   client.gateway_id);
          break;
        }
      }
      for (auto& client : clients_) {
        if (client.quarantined && client.connected && client.healthy &&
            !client.resyncing && !client.cache_synchronized &&
            dtu::proxy_transaction_quarantine_due(
                client.transaction_quarantine, now) &&
            queue_client_resync_locked(client) && resync_queued_count < app_config::kMaxClients) {
          snprintf(resync_queued_ids[resync_queued_count],
                   sizeof(resync_queued_ids[resync_queued_count]), "%s",
                   client.gateway_id);
          ++resync_queued_count;
        }
      }
      for (auto& client : clients_) {
        if (!client.quarantined || !client.connected || !client.healthy ||
            client.resyncing || !client.cache_synchronized ||
            !dtu::proxy_transaction_quarantine_due(
                client.transaction_quarantine, now)) {
          continue;
        }
        client.quarantined = false;
        client.quarantine_reason[0] = 0;
        if (probation_released_count < app_config::kMaxClients) {
          snprintf(probation_released_ids[probation_released_count],
                   sizeof(probation_released_ids[probation_released_count]),
                   "%s", client.gateway_id);
          ++probation_released_count;
        }
      }
    }
    roles_changed = !expired_sockets.empty() ||
                     missing_dtu_id[0] != 0 || probation_released_count > 0;
    if (!transition_active || roles_changed) {
      if (elect_master_locked()) roles_changed = true;
    }
    xSemaphoreGive(sem(mutex_));
    if (transition_timed_out) {
      g_events.add("warn", "network", "proxy network transition grace expired");
    }
    if (missing_dtu_id[0]) {
      g_events.addf("warn", "client",
                    "master %s has no active local DTU; trying next client",
                    missing_dtu_id);
    }
    for (size_t i = 0; i < probation_released_count; ++i) {
      g_events.addf("info", "cache",
                    "transaction probation ended for %s",
                    probation_released_ids[i]);
    }
    for (size_t i = 0; i < resync_queued_count; ++i) {
      g_events.addf("info", "client", "queued deferred cache resync for %s",
                    resync_queued_ids[i]);
    }
    for (int sock : expired_sockets) shutdown(sock, SHUT_RDWR);
    if (roles_changed) broadcast_roles_snapshot();
    vTaskDelay(pdMS_TO_TICKS(500));
  }
}

bool ClientCoordinator::elect_master_locked() {
  dtu::ClientRole previous_roles[app_config::kMaxClients] = {};
  for (size_t i = 0; i < app_config::kMaxClients; ++i) previous_roles[i] = clients_[i].role;
  char recovery_preferred[16] = {};
  snprintf(recovery_preferred, sizeof(recovery_preferred), "%s",
           commit_recovery_.preferred_master);
  const uint64_t now = now_ms();
  dtu::ProxyCommitRecoveryResolution recovery_resolution =
      dtu::ProxyCommitRecoveryResolution::NONE;
  const bool changed = dtu::proxy_elect_master_with_recovery(
      clients_, app_config::kDefaultPriority, commit_recovery_, now, &recovery_resolution,
      dtu::kMasterDtuProbeTimeoutMs);
  if (recovery_resolution ==
      dtu::ProxyCommitRecoveryResolution::RESTORED_PREFERRED) {
    g_events.addf("info", "cache",
                  "commit recovery restored master %s; protected DTU probe for %u ms",
                  recovery_preferred,
                  static_cast<unsigned>(dtu::kMasterDtuProbeTimeoutMs));
  } else if (recovery_resolution ==
             dtu::ProxyCommitRecoveryResolution::DEADLINE_EXPIRED) {
    g_events.add("warn", "cache",
                 "commit recovery deadline expired; elected available client");
  } else if (recovery_resolution ==
             dtu::ProxyCommitRecoveryResolution::RESTORED_PROBE_CONFIRMED) {
    g_events.addf("info", "client",
                  "restored master %s confirmed local DTU; probe guard ended",
                  recovery_preferred);
  } else if (recovery_resolution ==
             dtu::ProxyCommitRecoveryResolution::RESTORED_PROBE_EXPIRED) {
    g_events.addf("warn", "client",
                  "restored master %s DTU probe guard expired; elected available client",
                  recovery_preferred);
  } else if (recovery_resolution ==
             dtu::ProxyCommitRecoveryResolution::RESTORED_PROBE_LOST) {
    g_events.addf("warn", "client",
                  "restored master %s became ineligible during DTU probe guard; elected available client",
                  recovery_preferred);
  }
  for (size_t i = 0; i < app_config::kMaxClients; ++i) {
    if (clients_[i].connected && previous_roles[i] != clients_[i].role) {
      g_events.addf("info", "client", "role %s -> %u", clients_[i].gateway_id,
                    unsigned(clients_[i].role));
    }
  }
  return changed;
}

void ClientCoordinator::begin_master_recovery_locked(
    const ClientSlot& client, uint64_t now) {
  if (client.role != dtu::ClientRole::MASTER || client.gateway_id[0] == 0) {
    return;
  }
  const uint64_t lease_reference_ms =
      client.last_proxy_tx_ms != 0 ? client.last_proxy_tx_ms : now;
  const uint64_t deadline_ms = lease_reference_ms + dtu::kProxyWatchdogTimeoutMs +
                         app_config::kMasterLeaseSafetyMarginMs;
  dtu::proxy_begin_master_recovery_until(commit_recovery_, client.gateway_id,
                                         deadline_ms);
  last_commit_recovery_freeze_log_ms_ = 0;
}

uint32_t ClientCoordinator::quarantine_client_locked(ClientSlot& client,
                                                     const char* reason,
                                                     uint64_t now) {
  client.quarantined = true;
  snprintf(client.quarantine_reason, sizeof(client.quarantine_reason), "%s",
           reason != nullptr ? reason : "transaction failure");
  return dtu::proxy_transaction_quarantine_note_failure(
      client.transaction_quarantine, now,
      app_config::kClientTransactionQuarantineBaseMs,
      app_config::kClientTransactionQuarantineMaximumMs);
}

void ClientCoordinator::clear_client_quarantine_locked(ClientSlot& client) {
  client.quarantined = false;
  client.quarantine_reason[0] = 0;
  dtu::proxy_transaction_quarantine_clear(client.transaction_quarantine);
}

void ClientCoordinator::expire_client_liveness_locked(
    uint64_t now, std::vector<int>& expired_sockets) {
  for (const auto& client : clients_) {
    if (client.role != dtu::ClientRole::MASTER || !client.connected ||
        !client.healthy ||
        client.last_seen_ms == 0 || now < client.last_seen_ms ||
        now - client.last_seen_ms <= app_config::kClientLivenessTimeoutMs) {
      continue;
    }
    begin_master_recovery_locked(client, now);
  }
  dtu::ProxyExpiredClient expired[app_config::kMaxClients] = {};
  const size_t expired_count = dtu::proxy_expire_client_liveness(
      clients_, now, app_config::kClientLivenessTimeoutMs, expired);
  for (size_t i = 0; i < expired_count; ++i) {
    expired_sockets.push_back(expired[i].sock);
    g_events.addf("warn", "client", "liveness timeout %s", expired[i].gateway_id);
  }
}

#include "coordinator_internal.hpp"

using namespace coordinator_detail;

void ClientCoordinator::resync_worker_task_trampoline(void* arg) {
  static_cast<ClientCoordinator*>(arg)->resync_worker_task();
}

void ClientCoordinator::resync_worker_task() {
  while (true) {
    xSemaphoreTake(sem(resync_work_sem_), portMAX_DELAY);

    dtu::ProxyResyncTicket ticket;
    bool have_ticket = false;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    have_ticket = resync_queue_.pop(ticket);
    resync_worker_active_ = have_ticket;
    xSemaphoreGive(sem(mutex_));
    if (!have_ticket) continue;

    bool current_connection = false;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    current_connection =
        find_slot_by_connection_locked(ticket.sock, ticket.connection_epoch) >= 0;
    xSemaphoreGive(sem(mutex_));

    const bool synced =
        current_connection &&
        sync_cache_to_socket(ticket.sock, ticket.connection_epoch);
    bool shutdown_socket = false;
    uint32_t retry_ms = 0;
    char failed_gateway_id[16] = {};
    if (!synced && current_connection) {
      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      const int index = find_slot_by_connection_locked(
          ticket.sock, ticket.connection_epoch);
      if (index >= 0) {
        snprintf(failed_gateway_id, sizeof(failed_gateway_id), "%s",
                 clients_[index].gateway_id);
        retry_ms = quarantine_client_locked(clients_[index], "resync failed",
                                             now_ms());
        mark_client_inactive_locked(clients_[index], false, now_ms());
        elect_master_locked();
        shutdown_socket = true;
      }
      xSemaphoreGive(sem(mutex_));
    }
    if (shutdown_socket) shutdown(ticket.sock, SHUT_RDWR);
    if (failed_gateway_id[0]) {
      g_events.addf("warn", "client", "resync failed for %s; retry after %u ms",
                    failed_gateway_id, static_cast<unsigned>(retry_ms));
    }

    broadcast_roles_snapshot();
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    resync_worker_active_ = false;
    xSemaphoreGive(sem(mutex_));
  }
}

bool ClientCoordinator::sync_cache_to_socket(int sock,
                                             uint64_t connection_epoch) {
  auto fail = [this, sock, connection_epoch](const char* reason) -> bool {
    char gateway_id[16] = {};
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const int index =
        find_slot_by_connection_locked(sock, connection_epoch);
    if (index >= 0) {
      snprintf(gateway_id, sizeof(gateway_id), "%s", clients_[index].gateway_id);
    }
    xSemaphoreGive(sem(mutex_));
    if (gateway_id[0]) {
      g_events.addf("warn", "client", "cache resync failed for %s: %s",
                    gateway_id, reason);
    }
    return false;
  };
  int64_t budget_deadline_us = 0;
  auto budget_exhausted = [&budget_deadline_us]() {
    return budget_deadline_us != 0 &&
           esp_timer_get_time() >= budget_deadline_us;
  };

  while (true) {
    if (budget_exhausted()) return fail("resync time budget exhausted");
    dtu::CacheEntry entries[dtu::kMaxCacheEntries];
    size_t count = 0;
    uint64_t generation = 0;
    uint32_t transaction_timeout_ms = 0;
    uint32_t transaction_attempts = 0;
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    if (find_slot_by_connection_locked(sock, connection_epoch) < 0) {
      xSemaphoreGive(sem(mutex_));
      return false;
    }
    if (dtu::proxy_network_transition_active(network_transition_, now_ms()) ||
        client_scan_freeze_active_locked() ||
        !dtu::proxy_resync_can_start(cache_transaction_active_)) {
      xSemaphoreGive(sem(mutex_));
      const int64_t pause_started_us = esp_timer_get_time();
      vTaskDelay(pdMS_TO_TICKS(20));
      if (budget_deadline_us != 0) {
        budget_deadline_us += esp_timer_get_time() - pause_started_us;
      }
      continue;
    }
    cache_.copy_entries(entries, dtu::kMaxCacheEntries, count);
    generation = cache_generation_;
    transaction_timeout_ms = app_config::kCacheTransactionPhaseTimeoutMs;
    transaction_attempts = app_config::kCacheTransactionAttempts;
    xSemaphoreGive(sem(mutex_));
    if (budget_deadline_us == 0) {
      budget_deadline_us =
          esp_timer_get_time() + int64_t(app_config::kClientResyncBudgetMs) * 1000;
    }

    for (size_t i = 0; i < count; ++i) {
      if (budget_exhausted()) return fail("resync time budget exhausted");
      const auto& e = entries[i];
      if (!e.valid) continue;

      uint32_t sync_validity_ms = e.validity_ms;
      uint64_t seq = 0;
      dtu::ProxyTransactionTarget target = {};
      bool entry_expired = false;
      while (true) {
        if (budget_exhausted()) return fail("resync time budget exhausted");
        const uint64_t entry_now_ms = now_ms();
        if (!e.is_static) {
          const uint64_t age_ms = entry_now_ms >= e.committed_ms
                                      ? entry_now_ms - e.committed_ms
                                      : 0;
          if (age_ms >= e.validity_ms) {
            entry_expired = true;
            break;
          }
          sync_validity_ms = static_cast<uint32_t>(e.validity_ms - age_ms);
        }

        xSemaphoreTake(sem(mutex_), portMAX_DELAY);
        const int index =
            find_slot_by_connection_locked(sock, connection_epoch);
        const bool transition_active = dtu::proxy_network_transition_active(
            network_transition_, now_ms());
        const bool scan_freeze_active = client_scan_freeze_active_locked();
        if (index < 0) {
          xSemaphoreGive(sem(mutex_));
          return false;
        }
        if (!transition_active && !scan_freeze_active) {
          seq = ++sequence_number_;
          dtu::proxy_begin_single_cache_transaction(clients_[index], index, seq,
                                                    generation, target);
          xSemaphoreGive(sem(mutex_));
          break;
        }
        xSemaphoreGive(sem(mutex_));
        const int64_t pause_started_us = esp_timer_get_time();
        vTaskDelay(pdMS_TO_TICKS(20));
        budget_deadline_us += esp_timer_get_time() - pause_started_us;
      }
      if (entry_expired) continue;

      const std::vector<uint8_t> payload = dtu::make_cache_payload(
          e.request, e.request_len, e.response, e.response_len, e.is_static,
          sync_validity_ms);
      dtu::ProxyWaitStatus prepare_status = dtu::ProxyWaitStatus::WAITING;
      for (uint32_t attempt = 0; attempt < transaction_attempts; ++attempt) {
        if (budget_exhausted()) return fail("resync time budget exhausted");
        xSemaphoreTake(sem(mutex_), portMAX_DELAY);
        const bool needs_send = dtu::proxy_prepare_target_needs_send(
            clients_[target.index], target);
        xSemaphoreGive(sem(mutex_));
        if (needs_send &&
            !send_message(target.sock, dtu::MessageType::PREPARE_CACHE, seq,
                          generation, payload, connection_epoch)) {
          return fail("prepare send failed");
        }
        int64_t prepare_deadline_us = dtu::proxy_bounded_phase_deadline_us(
            esp_timer_get_time(), transaction_timeout_ms, budget_deadline_us);
        while (esp_timer_get_time() < prepare_deadline_us) {
          xSemaphoreTake(sem(mutex_), portMAX_DELAY);
          prepare_status = dtu::proxy_prepare_wait_status(clients_, &target, 1);
          const bool transition_active = dtu::proxy_network_transition_active(
              network_transition_, now_ms());
          xSemaphoreGive(sem(mutex_));
          if (prepare_status != dtu::ProxyWaitStatus::WAITING) break;
          if (transition_active) {
            const int64_t pause_started_us = esp_timer_get_time();
            vTaskDelay(pdMS_TO_TICKS(20));
            const int64_t pause_us = esp_timer_get_time() - pause_started_us;
            budget_deadline_us += pause_us;
            prepare_deadline_us += pause_us;
            continue;
          }
          vTaskDelay(pdMS_TO_TICKS(10));
        }
        if (prepare_status == dtu::ProxyWaitStatus::WAITING) {
          xSemaphoreTake(sem(mutex_), portMAX_DELAY);
          prepare_status = dtu::proxy_prepare_wait_status(clients_, &target, 1);
          xSemaphoreGive(sem(mutex_));
        }
        if (prepare_status != dtu::ProxyWaitStatus::WAITING) break;
      }
      if (budget_exhausted()) return fail("resync time budget exhausted");
      if (prepare_status != dtu::ProxyWaitStatus::COMPLETE) {
        send_message(target.sock, dtu::MessageType::ABORT, seq, generation, {},
                     connection_epoch);
        return fail(prepare_status == dtu::ProxyWaitStatus::FAILED ? "prepare rejected" : "prepare timeout");
      }

      dtu::ProxyWaitStatus commit_status = dtu::ProxyWaitStatus::WAITING;
      for (uint32_t attempt = 0; attempt < transaction_attempts; ++attempt) {
        if (budget_exhausted()) return fail("resync time budget exhausted");
        if (!send_message(target.sock, dtu::MessageType::COMMIT_CACHE, seq,
                          generation, {}, connection_epoch)) {
          return fail("commit send failed");
        }
        int64_t commit_deadline_us = dtu::proxy_bounded_phase_deadline_us(
            esp_timer_get_time(), transaction_timeout_ms, budget_deadline_us);
        while (esp_timer_get_time() < commit_deadline_us) {
          xSemaphoreTake(sem(mutex_), portMAX_DELAY);
          commit_status = dtu::proxy_commit_wait_status(clients_, &target, 1);
          const bool transition_active = dtu::proxy_network_transition_active(
              network_transition_, now_ms());
          xSemaphoreGive(sem(mutex_));
          if (commit_status != dtu::ProxyWaitStatus::WAITING) break;
          if (transition_active) {
            const int64_t pause_started_us = esp_timer_get_time();
            vTaskDelay(pdMS_TO_TICKS(20));
            const int64_t pause_us = esp_timer_get_time() - pause_started_us;
            budget_deadline_us += pause_us;
            commit_deadline_us += pause_us;
            continue;
          }
          vTaskDelay(pdMS_TO_TICKS(10));
        }
        if (commit_status == dtu::ProxyWaitStatus::WAITING) {
          xSemaphoreTake(sem(mutex_), portMAX_DELAY);
          commit_status = dtu::proxy_commit_wait_status(clients_, &target, 1);
          xSemaphoreGive(sem(mutex_));
        }
        if (commit_status != dtu::ProxyWaitStatus::WAITING) break;
      }
      if (commit_status != dtu::ProxyWaitStatus::COMPLETE) {
        if (budget_exhausted()) return fail("resync time budget exhausted");
        return fail(commit_status == dtu::ProxyWaitStatus::FAILED ? "commit rejected" : "commit ack timeout");
      }

      xSemaphoreTake(sem(mutex_), portMAX_DELAY);
      dtu::proxy_clear_successful_transaction(clients_, &target, 1);
      xSemaphoreGive(sem(mutex_));
    }

    char gateway_id[16] = {};
    xSemaphoreTake(sem(mutex_), portMAX_DELAY);
    const int index = find_slot_by_connection_locked(sock, connection_epoch);
    if (index < 0) {
      xSemaphoreGive(sem(mutex_));
      return false;
    }
    if (!dtu::proxy_resync_can_finish(generation, cache_generation_,
                                      cache_transaction_active_)) {
      xSemaphoreGive(sem(mutex_));
      vTaskDelay(pdMS_TO_TICKS(20));
      continue;
    }
    const uint64_t resync_completed_ms = now_ms();
    dtu::proxy_finish_client_resync(clients_[index], resync_completed_ms);
    clients_[index].cache_synchronized = true;
    clients_[index].committed_generation = generation;
    clients_[index].last_cache_ack_ms = resync_completed_ms;
    const bool preferred_master_retry =
        dtu::proxy_release_first_transaction_probation_for_preferred_master(
            clients_[index], commit_recovery_, resync_completed_ms,
            dtu::proxy_master_transaction_failure_retryable(
                clients_[index].quarantine_reason));
    if (preferred_master_retry) clients_[index].quarantine_reason[0] = 0;
    snprintf(gateway_id, sizeof(gateway_id), "%s", clients_[index].gateway_id);
    elect_master_locked();
    xSemaphoreGive(sem(mutex_));

    g_events.addf("info", "client", "cache resynced for %s generation %llu",
                  gateway_id, static_cast<unsigned long long>(generation));
    if (preferred_master_retry) {
      g_events.addf("info", "cache",
                    "restored %s after first transaction miss; next miss triggers failover",
                    gateway_id);
    }
    return true;
  }
}

bool ClientCoordinator::queue_client_resync_locked(ClientSlot& client) {
  if (!client.connected || !client.healthy || client.sock < 0) return false;
  if (client.resyncing) return true;
  client.resyncing = true;
  client.cache_synchronized = false;
  client.committed_generation = 0;
  if (!resync_queue_.push(
          dtu::ProxyResyncTicket(client.sock, client.connection_epoch))) {
    client.resyncing = false;
    return false;
  }
  if (resync_work_sem_ != nullptr) xSemaphoreGive(sem(resync_work_sem_));
  return true;
}

bool ClientCoordinator::cache_io_active_locked() const {
  if (cache_transaction_active_ || resync_worker_active_ ||
      resync_queue_.size() != 0) {
    return true;
  }
  for (const auto& client : clients_) {
    if (client.pending_sequence != 0 || client.wifi_scan_active ||
        client.resyncing) {
      return true;
    }
  }
  return false;
}

bool ClientCoordinator::client_scan_freeze_active_locked() const {
  for (const auto& client : clients_) {
    if (client.connected && client.healthy &&
        (client.wifi_scan_requested || client.wifi_scan_active)) {
      return true;
    }
  }
  return false;
}

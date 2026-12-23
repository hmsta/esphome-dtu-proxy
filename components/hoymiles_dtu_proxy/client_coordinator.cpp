#include "coordinator_internal.hpp"
#include "esp_random.h"
#include "esp_timer.h"

using namespace coordinator_detail;

void ClientCoordinator::init() {
  mutex_ = xSemaphoreCreateMutex();
  resync_work_sem_ =
      xSemaphoreCreateCounting(app_config::kResyncQueueDepth, 0);
  for (auto& client : clients_) {
    client.send_mutex = xSemaphoreCreateMutex();
  }
  ESP_ERROR_CHECK(mutex_ && resync_work_sem_ ? ESP_OK : ESP_ERR_NO_MEM);
  for (const auto &client : clients_) ESP_ERROR_CHECK(client.send_mutex ? ESP_OK : ESP_ERR_NO_MEM);
  dtu::proxy_begin_master_recovery_until(
      commit_recovery_, "", now_ms() + app_config::kCommitRecoveryHoldMs);
  const uint8_t meter_slave_id = meter_address_;
  if (dtu::build_read_holding_request(
          meter_slave_id, app_config::kKnownMeterStartRegister,
          app_config::kKnownMeterRegisterCount, active_master_request_)) {
    active_master_request_len_ = dtu::kModbusRequestLength;
    std::memcpy(learned_master_requests_[0], active_master_request_,
                dtu::kModbusRequestLength);
    learned_master_request_count_ = 1;
  }
  learned_master_request_cursor_ = 0;
#if defined(DTU_PROXY_BENCH_HEAP_STRESS) && DTU_PROXY_BENCH_HEAP_STRESS
  struct BenchCacheShape {
    uint16_t start_register;
    uint16_t register_count;
    bool is_static;
  };
  constexpr BenchCacheShape kBenchCacheShapes[] = {
      {0x0003, 1, true},  {0x0000, 1, true},
      {0x0001, 1, true},  {0x0006, 1, true},
      {0x2006, 44, false}, {0x101e, 18, false},
      {0x3000, 64, false},
  };
  const uint64_t seeded_ms = now_ms();
  for (const BenchCacheShape& shape : kBenchCacheShapes) {
    uint8_t request[dtu::kModbusRequestLength] = {};
    if (!dtu::build_read_holding_request(meter_slave_id, shape.start_register,
                                         shape.register_count, request)) {
      continue;
    }
    dtu::ModbusRequest parsed;
    if (dtu::parse_request(request, sizeof(request), parsed, meter_slave_id) !=
        dtu::ModbusStatus::OK) {
      continue;
    }
    std::vector<uint8_t> response(
        3u + static_cast<size_t>(shape.register_count) * 2u, 0);
    response[0] = meter_slave_id;
    response[1] = dtu::kReadHoldingRegisters;
    response[2] = static_cast<uint8_t>(shape.register_count * 2u);
    dtu::append_modbus_crc(response);
    const uint64_t generation = ++cache_generation_;
    cache_.put(parsed, request, sizeof(request), response.data(), response.size(),
               generation, seeded_ms, shape.is_static,
               shape.is_static ? 0 : 300000);
  }
  ESP_LOGW(TAG, "bench heap stress seeded %u cache entries",
           static_cast<unsigned>(cache_.size()));
#endif
  session_id_ = (uint64_t(esp_random()) << 32) | esp_random();
  ESP_LOGI(TAG, "session=%llu", static_cast<unsigned long long>(session_id_));
  g_events.addf("info", "proxy", "session started %llu",
                static_cast<unsigned long long>(session_id_));
}

bool ClientCoordinator::start_tcp_server() {
  if (resync_work_sem_ == nullptr ||
      xTaskCreate(&ClientCoordinator::resync_worker_task_trampoline,
                  "client_resync", app_config::kResyncWorkerTaskStackBytes,
                  this, 5, nullptr) != pdPASS) {
    ESP_LOGE(TAG, "failed to start cache resync worker task");
    g_events.add("error", "network", "failed to start cache resync worker task");
    return false;
  }
  if (xTaskCreate(&ClientCoordinator::tcp_server_task_trampoline, "client_tcp",
                  8192, this, 5, nullptr) != pdPASS) {
    ESP_LOGE(TAG, "failed to start TCP server task");
    g_events.add("error", "network", "failed to start client TCP server task");
    return false;
  }
  if (xTaskCreate(&ClientCoordinator::liveness_task_trampoline, "client_alive",
                  4096, this, 4, nullptr) != pdPASS) {
    ESP_LOGE(TAG, "failed to start client liveness task");
    g_events.add("error", "network", "failed to start client liveness task");
    return false;
  }
  return true;
}

bool ClientCoordinator::begin_network_transition(const char* reason) {
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  const uint64_t now = now_ms();
  const uint32_t grace_ms = app_config::kNetworkTransitionGraceMs;
  const bool started =
      !dtu::proxy_network_transition_active(network_transition_, now);
  if (started) {
    dtu::proxy_begin_network_transition(network_transition_, now, grace_ms);
  }
  xSemaphoreGive(sem(mutex_));
  if (started) {
    g_events.addf("info", "network",
                  "proxy network transition started (%s), grace %ums",
                  reason ? reason : "unspecified",
                  static_cast<unsigned>(grace_ms));
  }
  return started;
}

void ClientCoordinator::complete_network_transition() {
  bool was_active = false;
  bool election_settle_started = false;
  xSemaphoreTake(sem(mutex_), portMAX_DELAY);
  was_active = network_transition_.active;
  const uint64_t now = now_ms();
  if (was_active) {
    dtu::proxy_complete_network_transition(network_transition_, clients_, now);
  }
  dtu::proxy_begin_resource_settle(resource_admission_, now,
                                   app_config::kResourceRecoverySettleMs);
  election_settle_started = dtu::proxy_begin_reconnect_cohort_settle(
      commit_recovery_, clients_, now,
      app_config::kNetworkRecoveryElectionSettleMs);
  if (election_settle_started) last_commit_recovery_freeze_log_ms_ = 0;
  xSemaphoreGive(sem(mutex_));
  if (was_active) {
    g_events.add("info", "network", "proxy network transition recovered");
  }
  if (election_settle_started) {
    g_events.addf("info", "client",
                  "collecting reconnecting clients for %u ms before master election",
                  static_cast<unsigned>(
                      app_config::kNetworkRecoveryElectionSettleMs));
  }
}

uint64_t ClientCoordinator::now_ms() const {
  return uint64_t(esp_timer_get_time() / 1000);
}

#pragma once

#include <cstdint>
#include <vector>

#include "app_config.hpp"
#include "fleet.hpp"
#include "../hoymiles_dtu_common/dtu_cache.hpp"
#include "../hoymiles_dtu_common/dtu_protocol.hpp"
#include "../hoymiles_dtu_common/dtu_proxy_policy.hpp"
#include "../hoymiles_dtu_common/dtu_transaction_diagnostics.hpp"

class ClientCoordinator {
 public:
  explicit ClientCoordinator(uint8_t address) : meter_address_(address) {}
  uint8_t meter_address() const { return meter_address_; }

  // A bounded snapshot for native API publication. No transport callbacks under lock.
  struct Snapshot : dtu::FleetSnapshot {
    dtu::CacheEntry meter[2]{};
    size_t meter_count{};
    uint64_t generation{};
    size_t entries{};
    uint64_t sampled_ms{};
  };
  bool try_snapshot(Snapshot &out) const;
  void init();
  bool start_tcp_server();
  bool begin_network_transition(const char* reason);
  void complete_network_transition();
  bool commit_meter_sample(const dtu::ModbusRequest& parsed_request,
                           const uint8_t* request, uint16_t request_len,
                           const uint8_t* response, uint16_t response_len,
                           uint64_t now_ms, bool is_static,
                           uint32_t validity_ms);

  bool get_active_master_request(uint8_t* request, uint16_t& request_len);
  bool has_cache_entry(const dtu::ModbusRequest& request) const;

 private:
  struct ClientSlot {
    bool connected = false;
    bool healthy = false;
    bool ready = false;
    bool commit_ack = false;
    bool transaction_reject = false;
    bool resyncing = false;
    bool cache_synchronized = false;
    uint64_t pending_sequence = 0;
    uint64_t pending_generation = 0;
    uint64_t committed_generation = 0;
    uint64_t last_cache_ack_ms = 0;
    uint32_t prepare_timeouts = 0;
    uint32_t commit_timeouts = 0;
    dtu::ProxyCacheProtocolDiagnostics cache_protocol_diagnostics;
    bool quarantined = false;
    dtu::ProxyTransactionQuarantine transaction_quarantine;
    char quarantine_reason[32] = {};
    int sock = -1;
    uint64_t connection_epoch = 0;
    void* send_mutex = nullptr;
    char gateway_id[16] = {};
    dtu::ClientRole role = dtu::ClientRole::UNKNOWN;
    uint64_t last_seen_ms = 0;
    uint64_t last_proxy_tx_ms = 0;
    uint32_t reported_proxy_watchdog_ms =
        dtu::kProxyWatchdogTimeoutMs;
    uint64_t master_attempts = 0;
    bool wifi_report_valid = false;
    int8_t wifi_connected_rssi = 0;
    bool roaming_grace = false;
    uint64_t roaming_grace_deadline_ms = 0;
    uint64_t slave_present_until_ms = 0;
    bool master_dtu_confirmed = false;
    uint64_t master_probe_started_ms = 0;
    uint64_t last_local_request_ms = 0;
    bool wifi_scan_requested = false;
    bool wifi_scan_active = false;
    uint64_t wifi_scan_sequence = 0;
    uint64_t wifi_scan_deadline_ms = 0;
  };

  static void tcp_server_task_trampoline(void* arg);
  static void client_task_trampoline(void* arg);
  static void resync_worker_task_trampoline(void* arg);
  static void liveness_task_trampoline(void* arg);
  void tcp_server_task();
  void client_task(int sock);
  void resync_worker_task();
  void liveness_task();
  void handle_message(int sock, const dtu::Message& msg);
  bool register_hello(int sock, const dtu::Message& msg);
  void mark_socket_closed(
      int sock, dtu::ProxySocketCloseReason reason,
      int32_t error = 0);
  bool elect_master_locked();
  size_t expire_roaming_grace_locked(uint64_t now);
  void expire_client_liveness_locked(uint64_t now, std::vector<int>& expired_sockets);
  void mark_client_inactive_locked(ClientSlot& client, bool preserve_valid_roaming_grace,
                                   uint64_t now);
  void begin_master_recovery_locked(const ClientSlot& client, uint64_t now,
                                    uint64_t minimum_deadline_ms = 0);
  uint32_t quarantine_client_locked(ClientSlot& client, const char* reason,
                                    uint64_t now);
  void clear_client_quarantine_locked(ClientSlot& client);
  bool queue_client_resync_locked(ClientSlot& client);
  dtu::ProxyWaitStatus run_commit_phase(
      dtu::ProxyTransactionTarget* targets, size_t target_count,
      uint64_t sequence, uint64_t generation, uint32_t timeout_ms,
      uint32_t attempts);
  bool cache_io_active_locked() const;
  bool client_scan_freeze_active_locked() const;
  void broadcast_roles_snapshot();
  bool sync_cache_to_socket(int sock, uint64_t connection_epoch);
  bool send_message(int sock, dtu::MessageType type, uint64_t sequence,
                     uint64_t generation, const std::vector<uint8_t>& payload,
                     uint64_t expected_connection_epoch = 0);
  int find_slot_by_sock_locked(int sock) const;
  int find_slot_by_connection_locked(int sock,
                                     uint64_t connection_epoch) const;
  int find_or_assign_slot_locked(int sock, const char* gateway_id, int& duplicate_sock);
  uint64_t now_ms() const;
  const uint8_t meter_address_;
  mutable void* mutex_ = nullptr;
  void* resync_work_sem_ = nullptr;
  ClientSlot clients_[app_config::kMaxClients] = {};
  dtu::GatewayCounterOrigin counter_origins_[app_config::kMaxClients]{};
  dtu::FixedCacheStore cache_;
  uint64_t session_id_ = 0;
  uint64_t sequence_number_ = 0;
  uint64_t cache_generation_ = 0;
  uint64_t last_roaming_freeze_log_ms_ = 0;
  uint64_t last_network_transition_freeze_log_ms_ = 0;
  uint64_t last_commit_recovery_freeze_log_ms_ = 0;
  dtu::ProxyNetworkTransition network_transition_;
  dtu::ProxyResourceAdmissionState resource_admission_;
  uint64_t last_resource_admission_log_ms_ = 0;
  dtu::ProxyCommitRecovery commit_recovery_;
  bool cache_transaction_active_ = false;
  uint8_t connection_task_count_ = 0;
  dtu::ProxyResyncQueue<app_config::kResyncQueueDepth> resync_queue_;
  uint64_t next_connection_epoch_ = 0;
  bool resync_worker_active_ = false;
  dtu::ProxyDynamicPublishCadence<app_config::kMaxLearnedMasterRequests>
      dynamic_publish_cadence_;
  uint8_t active_master_request_[dtu::kModbusRequestLength] = {};
  uint16_t active_master_request_len_ = 0;
  uint8_t learned_master_requests_[app_config::kMaxLearnedMasterRequests][dtu::kModbusRequestLength] = {};
  uint8_t learned_master_request_count_ = 0;
  uint8_t learned_master_request_cursor_ = 0;
};

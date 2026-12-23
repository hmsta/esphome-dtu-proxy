#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "dtu_modbus.hpp"
#include "dtu_protocol.hpp"

namespace dtu {

constexpr size_t kProxyGatewayIdLength = 16;
constexpr size_t kProxyHelloPayloadLength = kProxyGatewayIdLength;

struct ProxyTransactionTarget {
  int index = -1;
  int sock = -1;
  uint64_t connection_epoch = 0;
  ClientRole role = ClientRole::UNKNOWN;
  char gateway_id[kProxyGatewayIdLength] = {};
};

inline bool proxy_partition_transaction_targets(
    const ProxyTransactionTarget* targets, size_t target_count,
    ProxyTransactionTarget* master_targets, size_t master_capacity,
    size_t& master_count, ProxyTransactionTarget* slave_targets,
    size_t slave_capacity, size_t& slave_count) {
  master_count = 0;
  slave_count = 0;
  for (size_t i = 0; i < target_count; ++i) {
    if (targets[i].role == ClientRole::MASTER) {
      if (master_count >= master_capacity) return false;
      master_targets[master_count++] = targets[i];
    } else if (targets[i].role == ClientRole::SLAVE) {
      if (slave_count >= slave_capacity) return false;
      slave_targets[slave_count++] = targets[i];
    } else {
      return false;
    }
  }
  return master_count == 1 && master_count + slave_count == target_count;
}

struct ProxyExpiredClient {
  int sock = -1;
  char gateway_id[kProxyGatewayIdLength] = {};
};

enum class ProxyWaitStatus {
  WAITING,
  COMPLETE,
  FAILED,
};

enum class ProxyCommitGate {
  READY,
  FREEZE_CLIENT_SCAN,
  FREEZE_ROAMING_CLIENT,
  FREEZE_RESYNCING_CLIENT,
};

struct ProxyCommitGateResult {
  ProxyCommitGate gate = ProxyCommitGate::READY;
  int index = -1;
  char gateway_id[kProxyGatewayIdLength] = {};
};

struct ProxyNetworkTransition {
  bool active = false;
  uint64_t deadline_ms = 0;
};

enum class ProxyResourceAdmissionDecision : uint8_t {
  ALLOW = 0,
  NETWORK_TRANSITION,
  RECOVERY_SETTLE,
  CONNECTION_SETUP_BUSY,
  RESYNC_BUSY,
  ADMISSION_STAGGER,
  LOW_FREE_HEAP,
  LOW_LARGEST_BLOCK,
};

struct ProxyResourceAdmissionState {
  uint64_t settle_until_ms = 0;
  uint64_t next_client_admission_ms = 0;
};

inline uint64_t proxy_resource_deadline(uint64_t now_ms, uint32_t delay_ms) {
  return now_ms > UINT64_MAX - delay_ms ? UINT64_MAX : now_ms + delay_ms;
}

inline void proxy_begin_resource_settle(ProxyResourceAdmissionState& state,
                                        uint64_t now_ms,
                                        uint32_t settle_ms) {
  const uint64_t deadline = proxy_resource_deadline(now_ms, settle_ms);
  if (deadline > state.settle_until_ms) state.settle_until_ms = deadline;
}

inline void proxy_note_client_admitted(ProxyResourceAdmissionState& state,
                                       uint64_t now_ms,
                                       uint32_t stagger_ms) {
  state.next_client_admission_ms =
      proxy_resource_deadline(now_ms, stagger_ms);
}

inline ProxyResourceAdmissionDecision proxy_resource_admission_decision(
    const ProxyResourceAdmissionState& state, bool network_transition_active,
    bool connection_setup_busy, bool resync_busy, uint64_t now_ms,
    uint32_t free_heap_bytes,
    uint32_t largest_free_block_bytes, uint32_t minimum_free_heap_bytes,
    uint32_t minimum_largest_free_block_bytes) {
  if (network_transition_active) {
    return ProxyResourceAdmissionDecision::NETWORK_TRANSITION;
  }
  if (now_ms < state.settle_until_ms) {
    return ProxyResourceAdmissionDecision::RECOVERY_SETTLE;
  }
  if (connection_setup_busy) {
    return ProxyResourceAdmissionDecision::CONNECTION_SETUP_BUSY;
  }
  if (resync_busy) return ProxyResourceAdmissionDecision::RESYNC_BUSY;
  if (now_ms < state.next_client_admission_ms) {
    return ProxyResourceAdmissionDecision::ADMISSION_STAGGER;
  }
  if (free_heap_bytes < minimum_free_heap_bytes) {
    return ProxyResourceAdmissionDecision::LOW_FREE_HEAP;
  }
  if (largest_free_block_bytes < minimum_largest_free_block_bytes) {
    return ProxyResourceAdmissionDecision::LOW_LARGEST_BLOCK;
  }
  return ProxyResourceAdmissionDecision::ALLOW;
}

inline ProxyResourceAdmissionDecision proxy_client_socket_admission_decision(
    const ProxyResourceAdmissionState& state, bool network_transition_active,
    bool connection_setup_busy, uint64_t now_ms, uint32_t free_heap_bytes,
    uint32_t largest_free_block_bytes, uint32_t minimum_free_heap_bytes,
    uint32_t minimum_largest_free_block_bytes) {
  // Client cache synchronization is already serialized by the bounded resync
  // worker and queue. The task limit and connection-setup guard bound socket
  // admission, so resync and management staggering must not force healthy
  // clients into a reconnect storm.
  ProxyResourceAdmissionState client_state = state;
  client_state.next_client_admission_ms = 0;
  return proxy_resource_admission_decision(
      client_state, network_transition_active, connection_setup_busy, false,
      now_ms, free_heap_bytes, largest_free_block_bytes,
      minimum_free_heap_bytes, minimum_largest_free_block_bytes);
}

inline const char* proxy_resource_admission_name(
    ProxyResourceAdmissionDecision decision) {
  switch (decision) {
    case ProxyResourceAdmissionDecision::NETWORK_TRANSITION:
      return "network transition";
    case ProxyResourceAdmissionDecision::RECOVERY_SETTLE:
      return "network recovery settle";
    case ProxyResourceAdmissionDecision::CONNECTION_SETUP_BUSY:
      return "client connection setup busy";
    case ProxyResourceAdmissionDecision::RESYNC_BUSY:
      return "cache resync busy";
    case ProxyResourceAdmissionDecision::ADMISSION_STAGGER:
      return "client admission stagger";
    case ProxyResourceAdmissionDecision::LOW_FREE_HEAP:
      return "low free heap";
    case ProxyResourceAdmissionDecision::LOW_LARGEST_BLOCK:
      return "low largest heap block";
    default:
      return "allowed";
  }
}

struct ProxyCommitRecovery {
  bool active = false;
  uint64_t deadline_ms = 0;
  bool restored_probe_guard_active = false;
  uint64_t restored_probe_deadline_ms = 0;
  char preferred_master[kProxyGatewayIdLength] = {};
};

struct ProxyTransactionQuarantine {
  uint8_t failure_streak = 0;
  uint32_t last_backoff_ms = 0;
  uint64_t retry_after_ms = 0;
};

inline uint32_t proxy_transaction_quarantine_note_failure(
    ProxyTransactionQuarantine& state, uint64_t now_ms, uint32_t base_ms,
    uint32_t maximum_ms) {
  if (maximum_ms < base_ms) maximum_ms = base_ms;
  const uint8_t shift = state.failure_streak > 30 ? 30 : state.failure_streak;
  uint64_t backoff = uint64_t(base_ms) << shift;
  if (backoff > maximum_ms) backoff = maximum_ms;
  if (state.failure_streak != UINT8_MAX) ++state.failure_streak;
  state.last_backoff_ms = static_cast<uint32_t>(backoff);
  state.retry_after_ms =
      now_ms > UINT64_MAX - backoff ? UINT64_MAX : now_ms + backoff;
  return state.last_backoff_ms;
}

inline bool proxy_transaction_quarantine_due(
    const ProxyTransactionQuarantine& state, uint64_t now_ms) {
  return state.failure_streak != 0 && now_ms >= state.retry_after_ms;
}

template <typename Client>
bool proxy_defer_resync_during_probation(const Client& client,
                                         const ProxyCommitRecovery& recovery,
                                         bool allow_preferred_first_retry,
                                         uint64_t now_ms) {
  if (!client.quarantined || client.transaction_quarantine.failure_streak == 0 ||
      proxy_transaction_quarantine_due(client.transaction_quarantine, now_ms)) {
    return false;
  }
  const bool preferred_first_retry =
      allow_preferred_first_retry &&
      client.transaction_quarantine.failure_streak == 1 && recovery.active &&
      now_ms < recovery.deadline_ms && recovery.preferred_master[0] != 0 &&
      std::strncmp(client.gateway_id, recovery.preferred_master,
                   kProxyGatewayIdLength) == 0;
  return !preferred_first_retry;
}

inline int64_t proxy_bounded_phase_deadline_us(int64_t now_us,
                                               uint32_t timeout_ms,
                                               int64_t budget_deadline_us) {
  const int64_t phase_deadline_us = now_us + int64_t(timeout_ms) * 1000;
  return phase_deadline_us < budget_deadline_us ? phase_deadline_us
                                                : budget_deadline_us;
}

inline uint64_t proxy_transaction_quarantine_remaining_ms(
    const ProxyTransactionQuarantine& state, uint64_t now_ms) {
  return state.retry_after_ms > now_ms ? state.retry_after_ms - now_ms : 0;
}

inline void proxy_transaction_quarantine_clear(
    ProxyTransactionQuarantine& state) {
  state = ProxyTransactionQuarantine{};
}

enum class ProxyCommitRecoveryResolution {
  NONE,
  WAITING,
  RESTORED_PREFERRED,
  DEADLINE_EXPIRED,
  RESTORED_PROBE_CONFIRMED,
  RESTORED_PROBE_EXPIRED,
  RESTORED_PROBE_LOST,
};

enum class ProxyHandshakeDecision {
  ACCEPT,
  REJECT_NON_HELLO,
  REJECT_DUPLICATE_HELLO,
};

enum class ProxyMasterDtuCheck {
  NONE,
  CONFIRMED,
  MISSING,
};

constexpr uint32_t kProxyHelloTimeoutMs = 5000;

inline bool proxy_cache_publish_due(bool is_static, uint64_t now_ms,
                                    uint64_t last_attempt_ms,
                                    uint32_t interval_ms) {
  if (is_static || last_attempt_ms == 0 || now_ms < last_attempt_ms) return true;
  return now_ms - last_attempt_ms >= interval_ms;
}

inline bool proxy_learned_meter_request_is_static(
    const ModbusRequest& request) {
  return request.start_register < 0x2000 &&
         !is_known_dynamic_meter_read(request);
}

inline bool proxy_same_meter_request(const ModbusRequest& a,
                                     const ModbusRequest& b) {
  return a.slave_id == b.slave_id && a.function == b.function &&
         a.start_register == b.start_register &&
         a.register_count == b.register_count;
}

template <size_t Capacity>
class ProxyDynamicPublishCadence {
 public:
  bool due(const ModbusRequest& request, uint64_t now_ms,
           uint32_t interval_ms) {
    Slot* slot = find_mutable(request);
    if (slot == nullptr) {
      slot = allocation_slot();
      slot->valid = true;
      slot->request = request;
      slot->last_attempt_ms = 0;
    }

    if (!proxy_cache_publish_due(false, now_ms, last_any_attempt_ms_,
                                 interval_ms)) {
      return false;
    }

    const uint64_t request_interval_ms =
        uint64_t(interval_ms) * tracked_request_count();
    return slot->last_attempt_ms == 0 || now_ms < slot->last_attempt_ms ||
           now_ms - slot->last_attempt_ms >= request_interval_ms;
  }

  void mark(const ModbusRequest& request, uint64_t now_ms) {
    Slot* slot = find_mutable(request);
    if (slot == nullptr) slot = allocation_slot();
    slot->valid = true;
    slot->request = request;
    slot->last_attempt_ms = now_ms;
    last_any_attempt_ms_ = now_ms;
  }

  uint64_t last_attempt_ms(const ModbusRequest& request) const {
    const Slot* slot = find(request);
    return slot == nullptr ? 0 : slot->last_attempt_ms;
  }

 private:
  static_assert(Capacity > 0, "publish cadence needs at least one slot");

  struct Slot {
    bool valid = false;
    ModbusRequest request;
    uint64_t last_attempt_ms = 0;
  };

  const Slot* find(const ModbusRequest& request) const {
    for (const auto& slot : slots_) {
      if (slot.valid && proxy_same_meter_request(slot.request, request)) {
        return &slot;
      }
    }
    return nullptr;
  }

  Slot* find_mutable(const ModbusRequest& request) {
    for (auto& slot : slots_) {
      if (slot.valid && proxy_same_meter_request(slot.request, request)) {
        return &slot;
      }
    }
    return nullptr;
  }

  Slot* allocation_slot() {
    Slot* oldest = &slots_[0];
    for (auto& slot : slots_) {
      if (!slot.valid) return &slot;
      if (slot.last_attempt_ms < oldest->last_attempt_ms) oldest = &slot;
    }
    return oldest;
  }

  size_t tracked_request_count() const {
    size_t count = 0;
    for (const auto& slot : slots_) {
      if (slot.valid) ++count;
    }
    return count;
  }

  Slot slots_[Capacity] = {};
  uint64_t last_any_attempt_ms_ = 0;
};

inline bool proxy_try_reserve_connection_task(uint8_t& active_tasks,
                                              uint8_t max_tasks) {
  if (active_tasks >= max_tasks) return false;
  ++active_tasks;
  return true;
}

inline void proxy_release_connection_task(uint8_t& active_tasks) {
  if (active_tasks > 0) --active_tasks;
}

struct ProxyResyncTicket {
  ProxyResyncTicket(int socket = -1, uint64_t epoch = 0)
      : sock(socket), connection_epoch(epoch) {}

  int sock;
  uint64_t connection_epoch;
};

template <size_t Capacity>
class ProxyResyncQueue {
 public:
  static_assert(Capacity > 0, "resync queue capacity must be positive");

  bool push(const ProxyResyncTicket& ticket) {
    if (count_ >= Capacity) return false;
    entries_[(head_ + count_) % Capacity] = ticket;
    ++count_;
    return true;
  }

  bool pop(ProxyResyncTicket& ticket) {
    if (count_ == 0) return false;
    ticket = entries_[head_];
    head_ = (head_ + 1) % Capacity;
    --count_;
    return true;
  }

  size_t size() const { return count_; }
  constexpr size_t capacity() const { return Capacity; }

 private:
  ProxyResyncTicket entries_[Capacity] = {};
  size_t head_ = 0;
  size_t count_ = 0;
};

inline ProxyHandshakeDecision proxy_handshake_decision(bool registered,
                                                        MessageType type) {
  if (registered) {
    return type == MessageType::HELLO
               ? ProxyHandshakeDecision::REJECT_DUPLICATE_HELLO
               : ProxyHandshakeDecision::ACCEPT;
  }
  return type == MessageType::HELLO
             ? ProxyHandshakeDecision::ACCEPT
             : ProxyHandshakeDecision::REJECT_NON_HELLO;
}

inline bool proxy_hello_deadline_expired(uint64_t accepted_ms,
                                         uint64_t now_ms,
                                         uint32_t timeout_ms =
                                             kProxyHelloTimeoutMs) {
  return now_ms >= accepted_ms && now_ms - accepted_ms >= timeout_ms;
}

inline void proxy_begin_network_transition(ProxyNetworkTransition& transition,
                                           uint64_t now_ms,
                                           uint32_t grace_ms) {
  transition.active = true;
  transition.deadline_ms = now_ms + grace_ms;
}

inline bool proxy_network_transition_active(
    const ProxyNetworkTransition& transition, uint64_t now_ms) {
  return transition.active && now_ms < transition.deadline_ms;
}

inline bool proxy_expire_network_transition(
    ProxyNetworkTransition& transition, uint64_t now_ms) {
  if (!transition.active || now_ms < transition.deadline_ms) return false;
  transition = {};
  return true;
}

template <typename Client, size_t ClientCount>
void proxy_complete_network_transition(ProxyNetworkTransition& transition,
                                       Client (&clients)[ClientCount],
                                       uint64_t now_ms) {
  transition = {};
  for (auto& client : clients) {
    if (client.connected && client.healthy) {
      client.last_seen_ms = now_ms;
      if (client.role == ClientRole::MASTER) {
        if (client.master_dtu_confirmed) {
          client.last_local_request_ms = now_ms;
        } else {
          client.master_probe_started_ms = now_ms;
        }
      }
    }
  }
}

inline bool proxy_gateway_id_equals(const char* a, const char* b) {
  return std::strncmp(a ? a : "", b ? b : "", kProxyGatewayIdLength) == 0;
}

inline bool proxy_gateway_id_char_valid(char value) {
  return (value >= 'A' && value <= 'Z') ||
         (value >= 'a' && value <= 'z') ||
         (value >= '0' && value <= '9') || value == '-' || value == '_';
}

inline void proxy_copy_gateway_id(char* out, const char* in) {
  if (out == nullptr) return;
  std::strncpy(out, in ? in : "", kProxyGatewayIdLength - 1);
  out[kProxyGatewayIdLength - 1] = 0;
}

inline void proxy_begin_commit_recovery(ProxyCommitRecovery& recovery,
                                        const char* preferred_master,
                                        uint64_t now_ms,
                                        uint32_t hold_ms) {
  recovery.active = true;
  recovery.deadline_ms = now_ms + hold_ms;
  recovery.restored_probe_guard_active = false;
  recovery.restored_probe_deadline_ms = 0;
  proxy_copy_gateway_id(recovery.preferred_master, preferred_master);
}

inline void proxy_begin_master_recovery_until(ProxyCommitRecovery& recovery,
                                              const char* preferred_master,
                                              uint64_t deadline_ms) {
  if (recovery.active &&
      proxy_gateway_id_equals(recovery.preferred_master, preferred_master) &&
      recovery.deadline_ms > deadline_ms) {
    deadline_ms = recovery.deadline_ms;
  }
  recovery.active = true;
  recovery.deadline_ms = deadline_ms;
  recovery.restored_probe_guard_active = false;
  recovery.restored_probe_deadline_ms = 0;
  proxy_copy_gateway_id(recovery.preferred_master, preferred_master);
}

inline bool proxy_gateway_id_valid(const char* gateway_id) {
  if (gateway_id == nullptr || gateway_id[0] == 0) return false;
  for (size_t i = 0; i < kProxyGatewayIdLength; ++i) {
    const char value = gateway_id[i];
    if (value == 0) return i > 0;
    if (i == kProxyGatewayIdLength - 1 ||
        !proxy_gateway_id_char_valid(value)) {
      return false;
    }
  }
  return false;
}

inline bool proxy_parse_hello_gateway_id(const uint8_t* payload,
                                         size_t payload_len,
                                         char (&gateway_id)[kProxyGatewayIdLength]) {
  std::memset(gateway_id, 0, sizeof(gateway_id));
  if (payload == nullptr || payload_len != kProxyHelloPayloadLength) return false;

  size_t id_len = 0;
  while (id_len < payload_len && payload[id_len] != 0) ++id_len;
  if (id_len == 0 || id_len >= kProxyGatewayIdLength) return false;
  for (size_t i = 0; i < id_len; ++i) {
    if (!proxy_gateway_id_char_valid(static_cast<char>(payload[i]))) return false;
  }
  for (size_t i = id_len; i < payload_len; ++i) {
    if (payload[i] != 0) return false;
  }
  std::memcpy(gateway_id, payload, id_len);
  return true;
}

inline bool proxy_resync_can_start(bool cache_transaction_active) {
  return !cache_transaction_active;
}

inline bool proxy_resync_can_finish(uint64_t snapshot_generation,
                                    uint64_t current_generation,
                                    bool cache_transaction_active) {
  return !cache_transaction_active && snapshot_generation == current_generation;
}

template <typename Client>
bool proxy_client_eligible(const Client& client, uint64_t now_ms) {
  return client.healthy && client.cache_synchronized && !client.resyncing &&
         !client.quarantined &&
         (client.connected ||
          (client.roaming_grace && now_ms < client.roaming_grace_deadline_ms));
}

// A positive slave STATUS renews a short lease, independent of cache ACKs.
// A master is governed exclusively by its own startup and activity deadlines.
template <typename Client>
void proxy_note_slave_presence(Client& client, bool present, uint64_t now_ms,
                               uint32_t lifetime_ms) {
  if (client.role == ClientRole::SLAVE) {
    client.slave_present_until_ms = present ? now_ms + lifetime_ms : 0;
  }
}

template <typename Client>
bool proxy_master_candidate_eligible(const Client& client, uint64_t now_ms) {
  if (!proxy_client_eligible(client, now_ms)) return false;
  if (client.role == ClientRole::MASTER)
    return client.master_dtu_confirmed || client.master_probe_started_ms != 0;
  return client.connected && client.slave_present_until_ms > now_ms;
}

template <typename Client, size_t ClientCount>
bool proxy_begin_reconnect_cohort_settle(
    ProxyCommitRecovery& recovery, const Client (&clients)[ClientCount],
    uint64_t now_ms, uint32_t settle_ms) {
  if ((recovery.active && now_ms < recovery.deadline_ms) ||
      (recovery.restored_probe_guard_active &&
       now_ms < recovery.restored_probe_deadline_ms)) {
    return false;
  }
  for (const auto& client : clients) {
    if (client.role == ClientRole::MASTER &&
        proxy_master_candidate_eligible(client, now_ms)) {
      return false;
    }
  }
  proxy_begin_commit_recovery(recovery, "", now_ms, settle_ms);
  return true;
}

template <typename Client>
bool proxy_release_first_transaction_probation_for_preferred_master(
    Client& client, const ProxyCommitRecovery& recovery, uint64_t now_ms,
    bool retryable_failure) {
  if (!retryable_failure || !recovery.active ||
      now_ms >= recovery.deadline_ms ||
      recovery.preferred_master[0] == 0 || !client.quarantined ||
      client.transaction_quarantine.failure_streak != 1 || !client.connected ||
      !client.healthy || client.resyncing || !client.cache_synchronized ||
      !proxy_gateway_id_equals(client.gateway_id, recovery.preferred_master)) {
    return false;
  }
  client.quarantined = false;
  return true;
}

inline bool proxy_master_transaction_failure_retryable(const char* reason) {
  if (reason == nullptr) return false;
  return std::strcmp(reason, "missing READY") == 0 ||
         std::strcmp(reason, "missing COMMIT_ACK") == 0 ||
         std::strcmp(reason, "PREPARE send failed") == 0 ||
         std::strcmp(reason, "ABORT send failed") == 0 ||
         std::strcmp(reason, "disconnected") == 0 ||
         std::strcmp(reason, "connection changed") == 0 ||
         std::strcmp(reason, "unhealthy") == 0;
}

template <typename Client>
bool proxy_note_local_request(Client& client, uint64_t now_ms, uint32_t lifetime_ms) {
  const bool restored = client.role != ClientRole::MASTER &&
                        client.slave_present_until_ms <= now_ms;
  if (client.role != ClientRole::MASTER) client.slave_present_until_ms = now_ms + lifetime_ms;
  client.last_local_request_ms = now_ms;
  if (client.role == ClientRole::MASTER) {
    client.master_dtu_confirmed = true;
    if (client.master_probe_started_ms == 0) {
      client.master_probe_started_ms = now_ms;
    }
  }
  return restored;
}

template <typename Client>
ProxyMasterDtuCheck proxy_check_master_dtu(Client& client, uint64_t now_ms,
                                           uint32_t probe_timeout_ms,
                                           uint32_t activity_timeout_ms) {
  if (client.role != ClientRole::MASTER || !client.connected ||
      !client.healthy || client.resyncing || !client.cache_synchronized) {
    return ProxyMasterDtuCheck::NONE;
  }
  if (client.roaming_grace) {
    if (client.master_dtu_confirmed) {
      client.last_local_request_ms = now_ms;
    } else {
      client.master_probe_started_ms = now_ms;
    }
    return ProxyMasterDtuCheck::NONE;
  }

  if (!client.master_dtu_confirmed) {
    if (client.master_probe_started_ms == 0 ||
        now_ms < client.master_probe_started_ms) {
      client.master_probe_started_ms = now_ms;
      return ProxyMasterDtuCheck::NONE;
    }
    if (now_ms - client.master_probe_started_ms <= probe_timeout_ms) {
      return ProxyMasterDtuCheck::NONE;
    }
  } else {
    if (client.last_local_request_ms != 0 &&
        now_ms >= client.last_local_request_ms &&
        now_ms - client.last_local_request_ms <= activity_timeout_ms) {
      return ProxyMasterDtuCheck::NONE;
    }
    if (client.last_local_request_ms == 0 ||
        now_ms < client.last_local_request_ms) {
      return ProxyMasterDtuCheck::NONE;
    }
  }

  client.slave_present_until_ms = 0;
  client.master_dtu_confirmed = false;
  client.master_probe_started_ms = 0;
  return ProxyMasterDtuCheck::MISSING;
}

template <typename Client>
void proxy_mark_client_inactive(Client& client, bool preserve_valid_roaming_grace,
                                uint64_t now_ms) {
  const bool keep_roaming_grace = preserve_valid_roaming_grace &&
                                  client.roaming_grace &&
                                  now_ms < client.roaming_grace_deadline_ms;
  client.connected = false;
  client.ready = false;
  client.commit_ack = false;
  client.transaction_reject = false;
  client.resyncing = false;
  client.pending_sequence = 0;
  client.pending_generation = 0;
  client.wifi_scan_requested = false;
  client.wifi_scan_active = false;
  client.wifi_scan_sequence = 0;
  client.wifi_scan_deadline_ms = 0;
  client.sock = -1;
  if (keep_roaming_grace) {
    client.healthy = true;
  } else {
    client.healthy = false;
    client.cache_synchronized = false;
    client.committed_generation = 0;
    client.roaming_grace = false;
    client.roaming_grace_deadline_ms = 0;
    client.slave_present_until_ms = 0;
    client.master_dtu_confirmed = false;
    client.master_probe_started_ms = 0;
    client.last_local_request_ms = 0;
    client.wifi_report_valid = false;
    client.wifi_connected_rssi = 0;
  }
}

template <typename Client, size_t ClientCount>
size_t proxy_expire_roaming_grace(Client (&clients)[ClientCount],
                                  uint64_t now_ms) {
  size_t expired_count = 0;
  for (auto& client : clients) {
    if (!client.roaming_grace || now_ms < client.roaming_grace_deadline_ms) continue;
    client.roaming_grace = false;
    client.roaming_grace_deadline_ms = 0;
    if (!client.connected) {
      client.healthy = false;
      client.cache_synchronized = false;
      client.committed_generation = 0;
    }
    ++expired_count;
  }
  return expired_count;
}

template <typename Client, size_t ClientCount>
int proxy_find_slot_by_sock(const Client (&clients)[ClientCount], int sock) {
  for (size_t i = 0; i < ClientCount; ++i) {
    if (clients[i].connected && clients[i].sock == sock) return int(i);
  }
  return -1;
}

template <typename Client, size_t ClientCount>
int proxy_find_or_assign_slot(Client (&clients)[ClientCount], int sock,
                              const char* gateway_id, uint64_t now_ms,
                              int& duplicate_sock) {
  duplicate_sock = -1;
  if (!proxy_gateway_id_valid(gateway_id)) return -1;
  for (size_t i = 0; i < ClientCount; ++i) {
    if (clients[i].gateway_id[0] &&
        proxy_gateway_id_equals(clients[i].gateway_id, gateway_id)) {
      if (clients[i].connected && clients[i].sock >= 0 && clients[i].sock != sock) {
        if (clients[i].roaming_grace && now_ms < clients[i].roaming_grace_deadline_ms) {
          duplicate_sock = clients[i].sock;
          clients[i].sock = sock;
          return int(i);
        }
        duplicate_sock = clients[i].sock;
        return -1;
      }
      clients[i].sock = sock;
      return int(i);
    }
  }

  for (size_t i = 0; i < ClientCount; ++i) {
    const bool reserved_for_roaming =
        clients[i].roaming_grace && now_ms < clients[i].roaming_grace_deadline_ms;
    if (!clients[i].connected && !reserved_for_roaming) {
      clients[i].quarantined = false;
      clients[i].transaction_quarantine = ProxyTransactionQuarantine{};
      proxy_copy_gateway_id(clients[i].gateway_id, gateway_id);
      clients[i].sock = sock;
      clients[i].role = ClientRole::SLAVE;
      clients[i].healthy = false;
      clients[i].cache_synchronized = false;
      clients[i].committed_generation = 0;
      clients[i].resyncing = false;
      clients[i].roaming_grace = false;
      clients[i].roaming_grace_deadline_ms = 0;
      return int(i);
    }
  }
  return -1;
}

template <typename Client>
void proxy_start_client_resync(Client& client, int sock, const char* gateway_id,
                               uint64_t now_ms) {
  const bool preserve_dtu_state =
      client.roaming_grace && now_ms < client.roaming_grace_deadline_ms;
  const bool master_dtu_confirmed = client.master_dtu_confirmed;
  const uint64_t master_probe_started_ms = client.master_probe_started_ms;
  const uint64_t last_local_request_ms = client.last_local_request_ms;
  proxy_copy_gateway_id(client.gateway_id, gateway_id);
  client.connected = true;
  client.healthy = true;
  client.resyncing = true;
  client.cache_synchronized = false;
  client.committed_generation = 0;
  client.last_seen_ms = now_ms;
  client.sock = sock;
  client.ready = false;
  client.commit_ack = false;
  client.transaction_reject = false;
  client.pending_sequence = 0;
  client.pending_generation = 0;
  client.roaming_grace = false;
  client.roaming_grace_deadline_ms = 0;
  client.wifi_scan_requested = false;
  client.wifi_scan_active = false;
  client.wifi_scan_sequence = 0;
  client.wifi_scan_deadline_ms = 0;
  if (!preserve_dtu_state) client.slave_present_until_ms = 0;
  client.master_dtu_confirmed =
      preserve_dtu_state ? master_dtu_confirmed : false;
  client.master_probe_started_ms =
      preserve_dtu_state
          ? (master_dtu_confirmed ? master_probe_started_ms : now_ms)
          : 0;
  client.last_local_request_ms =
      preserve_dtu_state
          ? (master_dtu_confirmed ? now_ms : last_local_request_ms)
          : 0;
  if (!preserve_dtu_state) {
    client.wifi_report_valid = false;
    client.wifi_connected_rssi = 0;
  }
}

template <typename Client>
void proxy_finish_client_resync(Client& client, uint64_t now_ms) {
  client.resyncing = false;
  client.cache_synchronized = true;
  client.ready = false;
  client.commit_ack = false;
  client.transaction_reject = false;
  client.pending_sequence = 0;
  client.pending_generation = 0;
  client.healthy = true;
  client.last_seen_ms = now_ms;
}

template <typename Client>
void proxy_start_roaming_grace(Client& client, uint64_t now_ms,
                               uint64_t grace_ms) {
  client.healthy = true;
  client.roaming_grace = true;
  client.roaming_grace_deadline_ms = now_ms + grace_ms;
}

template <typename Client, size_t PriorityCount>
size_t proxy_priority_rank(
    const Client& client,
    const char (&priority)[PriorityCount][kProxyGatewayIdLength]) {
  for (size_t p = 0; p < PriorityCount; ++p) {
    if (priority[p][0] != 0 &&
        proxy_gateway_id_equals(client.gateway_id, priority[p])) {
      return p;
    }
  }
  return PriorityCount;
}

constexpr int kProxyProvisionalMasterRssiHysteresisDb = 12;

template <typename Client, size_t PriorityCount>
bool proxy_master_candidate_better(
    const Client& candidate, const Client& current,
    const char (&priority)[PriorityCount][kProxyGatewayIdLength]) {
  if (candidate.wifi_report_valid != current.wifi_report_valid) {
    return candidate.wifi_report_valid;
  }
  if (candidate.wifi_report_valid &&
      candidate.wifi_connected_rssi != current.wifi_connected_rssi) {
    return candidate.wifi_connected_rssi > current.wifi_connected_rssi;
  }
  return proxy_priority_rank(candidate, priority) <
         proxy_priority_rank(current, priority);
}

template <typename Client, size_t PriorityCount>
bool proxy_provisional_master_should_yield(
    const Client& current, const Client& candidate,
    const char (&priority)[PriorityCount][kProxyGatewayIdLength]) {
  (void)priority;
  if (candidate.wifi_report_valid != current.wifi_report_valid) {
    return candidate.wifi_report_valid;
  }
  if (candidate.wifi_report_valid) {
    return int(candidate.wifi_connected_rssi) >=
           int(current.wifi_connected_rssi) +
               kProxyProvisionalMasterRssiHysteresisDb;
  }
  // Priority selects a new master when no master exists. It must not by itself
  // churn an already active provisional master before RSSI/presence evidence is
  // available.
  return false;
}

template <typename Client, size_t ClientCount, size_t PriorityCount>
int proxy_choose_master_index(Client (&clients)[ClientCount],
                              const char (&priority)[PriorityCount][kProxyGatewayIdLength],
                              uint64_t now_ms) {
  proxy_expire_roaming_grace(clients, now_ms);
  int provisional_master = -1;
  for (size_t i = 0; i < ClientCount; ++i) {
    if (clients[i].role == ClientRole::MASTER &&
        proxy_master_candidate_eligible(clients[i], now_ms)) {
      if (clients[i].master_dtu_confirmed) return int(i);
      provisional_master = int(i);
      break;
    }
  }

  int best = -1;
  for (size_t i = 0; i < ClientCount; ++i) {
    if (!proxy_master_candidate_eligible(clients[i], now_ms)) continue;
    if (best < 0 ||
        proxy_master_candidate_better(clients[i], clients[best], priority)) {
      best = int(i);
    }
  }
  if (provisional_master >= 0) {
    if (best < 0 || best == provisional_master ||
        !proxy_provisional_master_should_yield(
            clients[provisional_master], clients[best], priority)) {
      return provisional_master;
    }
    return best;
  }
  return best;
}

template <typename Client, size_t ClientCount>
bool proxy_assign_master_index(Client (&clients)[ClientCount], int master_index,
                               uint64_t now_ms) {
  bool changed = false;
  for (size_t i = 0; i < ClientCount; ++i) {
    const ClientRole next_role =
        (int(i) == master_index) ? ClientRole::MASTER : ClientRole::SLAVE;
    const bool becoming_master = clients[i].role != ClientRole::MASTER &&
                                 next_role == ClientRole::MASTER;
    if (clients[i].role != next_role) {
      changed = true;
      clients[i].slave_present_until_ms = 0;
    }
    clients[i].role = next_role;
    if (becoming_master) {
      clients[i].master_dtu_confirmed = false;
      clients[i].master_probe_started_ms = now_ms;
    } else if (next_role != ClientRole::MASTER) {
      clients[i].master_dtu_confirmed = false;
      clients[i].master_probe_started_ms = 0;
    }
  }
  return changed;
}

template <typename Client, size_t ClientCount, size_t PriorityCount>
bool proxy_elect_master(Client (&clients)[ClientCount],
                         const char (&priority)[PriorityCount][kProxyGatewayIdLength],
                         uint64_t now_ms) {
  return proxy_assign_master_index(
      clients, proxy_choose_master_index(clients, priority, now_ms), now_ms);
}

template <typename Client, size_t ClientCount, size_t PriorityCount>
bool proxy_elect_master_with_recovery(
    Client (&clients)[ClientCount],
    const char (&priority)[PriorityCount][kProxyGatewayIdLength],
    ProxyCommitRecovery& recovery, uint64_t now_ms,
    ProxyCommitRecoveryResolution* resolution = nullptr,
    uint32_t restored_probe_hold_ms = 0) {
  if (resolution != nullptr) *resolution = ProxyCommitRecoveryResolution::NONE;

  if (recovery.restored_probe_guard_active) {
    int restored_index = -1;
    for (size_t i = 0; i < ClientCount; ++i) {
      if (proxy_gateway_id_equals(clients[i].gateway_id,
                                  recovery.preferred_master)) {
        restored_index = static_cast<int>(i);
        break;
      }
    }

    if (restored_index >= 0 &&
        proxy_master_candidate_eligible(clients[restored_index], now_ms)) {
      if (clients[restored_index].master_dtu_confirmed) {
        recovery.restored_probe_guard_active = false;
        recovery.restored_probe_deadline_ms = 0;
        recovery.preferred_master[0] = 0;
        if (resolution != nullptr) {
          *resolution =
              ProxyCommitRecoveryResolution::RESTORED_PROBE_CONFIRMED;
        }
      } else if (now_ms < recovery.restored_probe_deadline_ms) {
        return proxy_assign_master_index(clients, restored_index, now_ms);
      } else {
        recovery.restored_probe_guard_active = false;
        recovery.restored_probe_deadline_ms = 0;
        recovery.preferred_master[0] = 0;
        if (resolution != nullptr) {
          *resolution = ProxyCommitRecoveryResolution::RESTORED_PROBE_EXPIRED;
        }
      }
    } else {
      recovery.restored_probe_guard_active = false;
      recovery.restored_probe_deadline_ms = 0;
      recovery.preferred_master[0] = 0;
      if (resolution != nullptr) {
        *resolution = ProxyCommitRecoveryResolution::RESTORED_PROBE_LOST;
      }
    }
    return proxy_elect_master(clients, priority, now_ms);
  }

  if (!recovery.active) return proxy_elect_master(clients, priority, now_ms);

  if (recovery.preferred_master[0] != 0) {
    for (size_t i = 0; i < ClientCount; ++i) {
      if (proxy_gateway_id_equals(clients[i].gateway_id,
                                  recovery.preferred_master) &&
          proxy_master_candidate_eligible(clients[i], now_ms)) {
        recovery.active = false;
        recovery.deadline_ms = 0;
        recovery.restored_probe_guard_active = restored_probe_hold_ms != 0;
        recovery.restored_probe_deadline_ms =
            recovery.restored_probe_guard_active
                ? now_ms + restored_probe_hold_ms
                : 0;
        if (!recovery.restored_probe_guard_active) {
          recovery.preferred_master[0] = 0;
        }
        if (resolution != nullptr) {
          *resolution = ProxyCommitRecoveryResolution::RESTORED_PREFERRED;
        }
        return proxy_assign_master_index(clients, static_cast<int>(i), now_ms);
      }
    }
  }

  if (now_ms < recovery.deadline_ms) {
    if (resolution != nullptr) {
      *resolution = ProxyCommitRecoveryResolution::WAITING;
    }
    return proxy_assign_master_index(clients, -1, now_ms);
  }

  recovery.active = false;
  recovery.deadline_ms = 0;
  recovery.restored_probe_guard_active = false;
  recovery.restored_probe_deadline_ms = 0;
  recovery.preferred_master[0] = 0;
  if (resolution != nullptr) {
    *resolution = ProxyCommitRecoveryResolution::DEADLINE_EXPIRED;
  }
  return proxy_elect_master(clients, priority, now_ms);
}

template <typename Client, size_t ClientCount, size_t ExpiredCapacity>
size_t proxy_expire_client_liveness(Client (&clients)[ClientCount], uint64_t now_ms,
                                    uint32_t liveness_timeout_ms,
                                    ProxyExpiredClient (&expired)[ExpiredCapacity]) {
  size_t expired_count = 0;
  for (auto& client : clients) {
    if (!client.connected || !client.healthy) continue;
    if (client.wifi_scan_active) continue;
    if (client.last_seen_ms == 0) continue;
    if (now_ms < client.last_seen_ms ||
        now_ms - client.last_seen_ms <= liveness_timeout_ms) {
      continue;
    }
    const int sock = client.sock;
    char gateway_id[kProxyGatewayIdLength] = {};
    proxy_copy_gateway_id(gateway_id, client.gateway_id);
    proxy_mark_client_inactive(client, true, now_ms);
    if (sock >= 0 && expired_count < ExpiredCapacity) {
      expired[expired_count].sock = sock;
      proxy_copy_gateway_id(expired[expired_count].gateway_id, gateway_id);
      ++expired_count;
    }
  }
  return expired_count;
}

template <typename Client, size_t ClientCount>
ProxyCommitGateResult proxy_cache_commit_gate(Client (&clients)[ClientCount],
                                              uint64_t now_ms) {
  ProxyCommitGateResult result;
  for (size_t i = 0; i < ClientCount; ++i) {
    const auto& client = clients[i];
    if (client.connected && client.healthy &&
        (client.wifi_scan_requested || client.wifi_scan_active)) {
      result.gate = ProxyCommitGate::FREEZE_CLIENT_SCAN;
      result.index = int(i);
      proxy_copy_gateway_id(result.gateway_id, client.gateway_id);
      return result;
    }
  }
  for (size_t i = 0; i < ClientCount; ++i) {
    const auto& client = clients[i];
    const bool roaming = client.roaming_grace &&
                         now_ms < client.roaming_grace_deadline_ms;
    if (roaming && (client.connected || client.role == ClientRole::MASTER)) {
      result.gate = ProxyCommitGate::FREEZE_ROAMING_CLIENT;
      result.index = int(i);
      proxy_copy_gateway_id(result.gateway_id, client.gateway_id);
      return result;
    }
  }
  for (size_t i = 0; i < ClientCount; ++i) {
    const auto& client = clients[i];
    if (client.connected && client.healthy && client.resyncing) {
      result.gate = ProxyCommitGate::FREEZE_RESYNCING_CLIENT;
      result.index = int(i);
      proxy_copy_gateway_id(result.gateway_id, client.gateway_id);
      return result;
    }
  }
  return result;
}

struct ProxyClientScanGrant {
  int index = -1;
  int sock = -1;
  uint64_t connection_epoch = 0;
  uint64_t sequence = 0;
  char gateway_id[kProxyGatewayIdLength] = {};
};

inline bool proxy_commit_recovery_blocks_client_scan(
    const ProxyCommitRecovery& recovery) {
  return recovery.active || recovery.restored_probe_guard_active;
}

template <typename Client, size_t ClientCount>
bool proxy_client_scan_request_blocked(
    const Client (&clients)[ClientCount], bool cache_io_active,
    bool network_transition_active, const ProxyCommitRecovery& recovery) {
  if (cache_io_active || network_transition_active ||
      proxy_commit_recovery_blocks_client_scan(recovery)) {
    return true;
  }
  for (const auto& client : clients) {
    if (client.connected && client.healthy &&
        (client.wifi_scan_requested || client.wifi_scan_active)) {
      return true;
    }
  }
  return false;
}

template <typename Client, size_t ClientCount, size_t NoticeCapacity>
size_t proxy_defer_requested_client_scans(
    Client (&clients)[ClientCount],
    ProxyClientScanGrant (&notices)[NoticeCapacity]) {
  size_t notice_count = 0;
  for (size_t i = 0; i < ClientCount; ++i) {
    auto& client = clients[i];
    if (!client.wifi_scan_requested || client.wifi_scan_active) continue;
    if (client.connected && client.healthy && client.sock >= 0 &&
        client.wifi_scan_sequence != 0 && notice_count < NoticeCapacity) {
      auto& notice = notices[notice_count++];
      notice.index = static_cast<int>(i);
      notice.sock = client.sock;
      notice.connection_epoch = client.connection_epoch;
      notice.sequence = client.wifi_scan_sequence;
      proxy_copy_gateway_id(notice.gateway_id, client.gateway_id);
    }
    client.wifi_scan_requested = false;
    client.wifi_scan_sequence = 0;
    client.wifi_scan_deadline_ms = 0;
  }
  return notice_count;
}

template <typename Client, size_t ClientCount>
bool proxy_grant_next_client_scan(Client (&clients)[ClientCount],
                                  bool cache_io_active,
                                  bool network_transition_active,
                                  uint64_t now_ms, uint32_t lease_ms,
                                  ProxyClientScanGrant& grant) {
  grant = {};
  if (cache_io_active || network_transition_active) return false;
  for (const auto& client : clients) {
    if (client.connected && client.healthy && client.wifi_scan_active) {
      return false;
    }
  }
  for (size_t i = 0; i < ClientCount; ++i) {
    auto& client = clients[i];
    if (!client.connected || !client.healthy || !client.wifi_scan_requested ||
        client.sock < 0 || client.wifi_scan_sequence == 0) {
      continue;
    }
    client.wifi_scan_requested = false;
    client.wifi_scan_active = true;
    client.wifi_scan_deadline_ms = now_ms + lease_ms;
    grant.index = int(i);
    grant.sock = client.sock;
    grant.connection_epoch = client.connection_epoch;
    grant.sequence = client.wifi_scan_sequence;
    proxy_copy_gateway_id(grant.gateway_id, client.gateway_id);
    return true;
  }
  return false;
}

template <typename Client>
bool proxy_complete_client_scan(Client& client, uint64_t sequence,
                                uint64_t now_ms) {
  if (sequence == 0 || client.wifi_scan_sequence != sequence) return false;
  client.wifi_scan_requested = false;
  client.wifi_scan_active = false;
  client.wifi_scan_sequence = 0;
  client.wifi_scan_deadline_ms = 0;
  client.last_seen_ms = now_ms;
  return true;
}

template <typename Client, size_t ClientCount, size_t ExpiredCapacity>
size_t proxy_expire_client_scans(
    Client (&clients)[ClientCount], uint64_t now_ms,
    ProxyExpiredClient (&expired_clients)[ExpiredCapacity]) {
  size_t expired = 0;
  for (auto& client : clients) {
    if ((!client.wifi_scan_requested && !client.wifi_scan_active) ||
        client.wifi_scan_deadline_ms == 0 ||
        now_ms < client.wifi_scan_deadline_ms) {
      continue;
    }
    const int sock = client.sock;
    char gateway_id[kProxyGatewayIdLength] = {};
    proxy_copy_gateway_id(gateway_id, client.gateway_id);
    proxy_mark_client_inactive(client, false, now_ms);
    if (sock >= 0 && expired < ExpiredCapacity) {
      expired_clients[expired].sock = sock;
      proxy_copy_gateway_id(expired_clients[expired].gateway_id, gateway_id);
    }
    ++expired;
  }
  return expired;
}

template <typename Client, size_t ClientCount>
size_t proxy_expire_client_scans(Client (&clients)[ClientCount],
                                 uint64_t now_ms) {
  ProxyExpiredClient expired[ClientCount] = {};
  return proxy_expire_client_scans(clients, now_ms, expired);
}

template <typename Client, size_t ClientCount, size_t TargetCapacity>
size_t proxy_begin_cache_transaction(Client (&clients)[ClientCount],
                                     uint64_t sequence, uint64_t generation,
                                     ProxyTransactionTarget (&targets)[TargetCapacity]) {
  size_t target_count = 0;
  for (size_t i = 0; i < ClientCount; ++i) {
    auto& client = clients[i];
    client.ready = false;
    client.commit_ack = false;
    client.transaction_reject = false;
    client.pending_sequence = 0;
    client.pending_generation = 0;
    if (client.connected && client.healthy && client.cache_synchronized &&
        !client.quarantined &&
        !client.resyncing && !client.wifi_scan_requested &&
        !client.wifi_scan_active && client.sock >= 0) {
      client.pending_sequence = sequence;
      client.pending_generation = generation;
      if (target_count < TargetCapacity) {
        targets[target_count].index = int(i);
        targets[target_count].sock = client.sock;
        targets[target_count].connection_epoch = client.connection_epoch;
        targets[target_count].role = client.role;
        proxy_copy_gateway_id(targets[target_count].gateway_id, client.gateway_id);
        ++target_count;
      }
    }
  }
  return target_count;
}

template <typename Client>
void proxy_begin_single_cache_transaction(Client& client, int index,
                                          uint64_t sequence,
                                          uint64_t generation,
                                          ProxyTransactionTarget& target) {
  client.ready = false;
  client.commit_ack = false;
  client.transaction_reject = false;
  client.pending_sequence = sequence;
  client.pending_generation = generation;
  target.index = index;
  target.sock = client.sock;
  target.connection_epoch = client.connection_epoch;
  target.role = client.role;
  proxy_copy_gateway_id(target.gateway_id, client.gateway_id);
}

template <typename Client>
ProxyWaitStatus proxy_prepare_wait_status(Client* clients,
                                          const ProxyTransactionTarget* targets,
                                          size_t target_count) {
  bool all_ready = true;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    const auto& client = clients[target.index];
    if (client.transaction_reject || !client.connected || !client.healthy ||
        client.sock != target.sock ||
        client.connection_epoch != target.connection_epoch) {
      return ProxyWaitStatus::FAILED;
    }
    if (!client.ready) all_ready = false;
  }
  return all_ready ? ProxyWaitStatus::COMPLETE : ProxyWaitStatus::WAITING;
}

template <typename Client>
bool proxy_prepare_all_resolved(Client* clients,
                                const ProxyTransactionTarget* targets,
                                size_t target_count) {
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    const auto& client = clients[target.index];
    const bool failed = client.transaction_reject || !client.connected ||
                        !client.healthy || client.sock != target.sock ||
                        client.connection_epoch != target.connection_epoch;
    if (!failed && !client.ready) return false;
  }
  return true;
}

template <typename Client>
ProxyWaitStatus proxy_commit_wait_status(Client* clients,
                                         const ProxyTransactionTarget* targets,
                                         size_t target_count) {
  bool all_committed = true;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    const auto& client = clients[target.index];
    if (client.transaction_reject || !client.connected || !client.healthy ||
        client.sock != target.sock ||
        client.connection_epoch != target.connection_epoch) {
      return ProxyWaitStatus::FAILED;
    }
    if (!client.commit_ack) all_committed = false;
  }
  return all_committed ? ProxyWaitStatus::COMPLETE : ProxyWaitStatus::WAITING;
}

template <typename Client>
size_t proxy_apply_prepare_failure(Client* clients,
                                   const ProxyTransactionTarget* targets,
                                   size_t target_count, uint64_t now_ms,
                                   int* shutdown_socks,
                                   size_t shutdown_capacity) {
  size_t shutdown_count = 0;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    auto& client = clients[target.index];
    if (client.sock != target.sock ||
        client.connection_epoch != target.connection_epoch) {
      continue;
    }
    const bool failed = client.transaction_reject || !client.connected ||
                        !client.healthy || !client.ready;
    if (failed) {
      if (client.connected && client.sock >= 0 && shutdown_count < shutdown_capacity) {
        shutdown_socks[shutdown_count++] = client.sock;
      }
      const bool preserve_roaming = client.role == ClientRole::MASTER &&
                                    client.roaming_grace &&
                                    now_ms < client.roaming_grace_deadline_ms;
      proxy_mark_client_inactive(client, preserve_roaming, now_ms);
    } else {
      client.ready = false;
      client.commit_ack = false;
      client.transaction_reject = false;
      client.pending_sequence = 0;
      client.pending_generation = 0;
    }
  }
  return shutdown_count;
}

template <typename Client>
size_t proxy_apply_prepare_timeout(Client* clients,
                                   const ProxyTransactionTarget* targets,
                                   size_t target_count, uint64_t now_ms,
                                   int* shutdown_socks,
                                   size_t shutdown_capacity) {
  size_t shutdown_count = 0;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    auto& client = clients[target.index];
    if (client.sock != target.sock ||
        client.connection_epoch != target.connection_epoch) {
      continue;
    }
    if (!client.ready || client.transaction_reject) {
      if (client.connected && client.sock >= 0 &&
          shutdown_count < shutdown_capacity) {
        shutdown_socks[shutdown_count++] = client.sock;
      }
      proxy_mark_client_inactive(client, false, now_ms);
    } else {
      client.ready = false;
      client.commit_ack = false;
      client.transaction_reject = false;
      client.pending_sequence = 0;
      client.pending_generation = 0;
    }
  }
  return shutdown_count;
}

template <typename Client>
size_t proxy_apply_commit_failure(Client* clients,
                                  const ProxyTransactionTarget* targets,
                                  size_t target_count, uint64_t now_ms,
                                  int* shutdown_socks,
                                  size_t shutdown_capacity) {
  size_t shutdown_count = 0;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    auto& client = clients[target.index];
    if (client.connected && client.sock == target.sock &&
        client.connection_epoch == target.connection_epoch) {
      if (shutdown_count < shutdown_capacity) shutdown_socks[shutdown_count++] = client.sock;
      const bool preserve_roaming = client.role == ClientRole::MASTER &&
                                    client.roaming_grace &&
                                    now_ms < client.roaming_grace_deadline_ms;
      proxy_mark_client_inactive(client, preserve_roaming, now_ms);
    }
  }
  return shutdown_count;
}

template <typename Client>
size_t proxy_apply_selective_commit_result(
    Client* clients, const ProxyTransactionTarget* targets,
    size_t target_count, uint64_t now_ms, int* shutdown_socks,
    size_t shutdown_capacity) {
  size_t shutdown_count = 0;
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    auto& client = clients[target.index];
    const bool same_connection =
        client.sock == target.sock &&
        client.connection_epoch == target.connection_epoch;
    if (!same_connection) continue;
    const bool committed = client.connected && client.healthy &&
                           !client.transaction_reject && client.commit_ack;
    if (committed) {
      client.pending_sequence = 0;
      client.pending_generation = 0;
      client.ready = false;
      client.commit_ack = false;
      client.transaction_reject = false;
      continue;
    }
    if (client.connected && client.sock >= 0 &&
        shutdown_count < shutdown_capacity) {
      shutdown_socks[shutdown_count++] = client.sock;
    }
    proxy_mark_client_inactive(client, false, now_ms);
  }
  return shutdown_count;
}

template <typename Client>
void proxy_clear_successful_transaction(Client* clients,
                                        const ProxyTransactionTarget* targets,
                                        size_t target_count) {
  for (size_t i = 0; i < target_count; ++i) {
    const auto& target = targets[i];
    auto& client = clients[target.index];
    if (client.sock == target.sock &&
        client.connection_epoch == target.connection_epoch) {
      client.pending_sequence = 0;
      client.pending_generation = 0;
      client.ready = false;
      client.commit_ack = false;
      client.transaction_reject = false;
    }
  }
}

template <typename Client>
bool proxy_pending_matches(const Client& client, uint64_t sequence,
                           uint64_t generation) {
  return client.pending_sequence == sequence &&
         client.pending_generation == generation;
}

template <typename Client>
bool proxy_prepare_target_needs_send(const Client& client,
                                     const ProxyTransactionTarget& target) {
  return client.connected && client.healthy && !client.ready &&
         !client.transaction_reject && client.sock == target.sock &&
         client.connection_epoch == target.connection_epoch;
}

template <typename Client>
bool proxy_mark_ready(Client& client, uint64_t sequence, uint64_t generation) {
  if (!proxy_pending_matches(client, sequence, generation)) return false;
  client.ready = true;
  return true;
}

template <typename Client>
bool proxy_mark_transaction_reject(Client& client, uint64_t sequence,
                                   uint64_t generation) {
  if (!proxy_pending_matches(client, sequence, generation)) return false;
  client.transaction_reject = true;
  return true;
}

template <typename Client>
bool proxy_mark_commit_ack(Client& client, uint64_t sequence, uint64_t generation) {
  if (!proxy_pending_matches(client, sequence, generation)) return false;
  client.commit_ack = true;
  return true;
}

template <typename Client, size_t ClientCount>
int proxy_accept_session_message(Client (&clients)[ClientCount], int sock,
                                 uint64_t message_session_id,
                                 uint64_t expected_session_id,
                                 uint64_t now_ms, bool& session_ok) {
  const int index = proxy_find_slot_by_sock(clients, sock);
  session_ok = index >= 0 && message_session_id == expected_session_id;
  if (session_ok) {
    clients[index].last_seen_ms = now_ms;
    clients[index].healthy = true;
  }
  return index;
}

}  // namespace dtu

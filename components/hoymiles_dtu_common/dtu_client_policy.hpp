#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "dtu_cache.hpp"
#include "dtu_modbus.hpp"
#include "dtu_protocol.hpp"

namespace dtu {

struct ClientProtocolState {
  uint64_t session_id = 0;
  uint64_t prepared_sequence = 0;
  uint64_t prepared_generation = 0;
  uint64_t last_commit_sequence = 0;
  uint64_t last_commit_generation = 0;
  ClientRole role = ClientRole::UNKNOWN;
  CacheEntry prepared;
};

enum class ClientPrepareResult {
  READY,
  REJECT,
};

enum class ClientCommitResult {
  REJECT,
  ACK_COMMITTED,
  ACK_DUPLICATE,
};

struct ClientBusDecision {
  bool report_local_request = false;
  bool send_master_response = false;
  bool send_owner_nudge = false;
  bool inject_observed_transaction = false;
};

inline void client_clear_prepared(ClientProtocolState& state) {
  state.prepared = CacheEntry{};
  state.prepared_sequence = 0;
  state.prepared_generation = 0;
}

inline void client_reset_session(ClientProtocolState& state,
                                 uint64_t session_id) {
  state.session_id = session_id;
  state.role = ClientRole::UNKNOWN;
  client_clear_prepared(state);
  state.last_commit_sequence = 0;
  state.last_commit_generation = 0;
}

inline bool client_session_valid(const ClientProtocolState& state,
                                 uint64_t session_id) {
  return state.session_id != 0 && session_id == state.session_id;
}

inline bool client_apply_role_set(ClientProtocolState& state,
                                  const std::vector<uint8_t>& payload,
                                  ClientRole& new_role) {
  if (!parse_role_payload(payload, new_role)) return false;
  state.role = new_role;
  return true;
}

inline ClientPrepareResult client_prepare_cache(ClientProtocolState& state,
                                                const Message& msg,
                                                uint64_t now_ms) {
  client_clear_prepared(state);

  std::vector<uint8_t> request;
  std::vector<uint8_t> response;
  bool is_static = false;
  uint32_t validity_ms = 0;
  if (!parse_cache_payload(msg.payload, request, response, is_static,
                           validity_ms)) {
    return ClientPrepareResult::REJECT;
  }

  ModbusRequest parsed;
  if (parse_request_any_slave(request.data(), request.size(), parsed) !=
          ModbusStatus::OK ||
      validate_response(response.data(), response.size(), parsed) !=
          ModbusStatus::OK) {
    return ClientPrepareResult::REJECT;
  }

  CacheEntry next;
  next.valid = true;
  next.is_static = is_static;
  next.key = key_from_request(parsed);
  next.generation = msg.header.cache_generation;
  next.committed_ms = now_ms;
  next.validity_ms = validity_ms;
  next.request_len = uint16_t(request.size());
  next.response_len = uint16_t(response.size());
  std::memcpy(next.request, request.data(), request.size());
  std::memcpy(next.response, response.data(), response.size());

  state.prepared = next;
  state.prepared_sequence = msg.header.sequence_number;
  state.prepared_generation = msg.header.cache_generation;
  return ClientPrepareResult::READY;
}

inline ClientCommitResult client_apply_commit(ClientProtocolState& state,
                                              FixedCacheStore& committed,
                                              const MessageHeader& header) {
  const bool have_prior_commit =
      state.last_commit_sequence != 0 || state.last_commit_generation != 0;
  if (have_prior_commit &&
      state.last_commit_sequence == header.sequence_number &&
      state.last_commit_generation == header.cache_generation) {
    return ClientCommitResult::ACK_DUPLICATE;
  }

  if (!state.prepared.valid ||
      state.prepared_sequence != header.sequence_number ||
      state.prepared_generation != header.cache_generation) {
    return ClientCommitResult::REJECT;
  }

  ModbusRequest parsed;
  if (parse_request_any_slave(state.prepared.request,
                              state.prepared.request_len,
                              parsed) != ModbusStatus::OK) {
    return ClientCommitResult::REJECT;
  }

  if (!committed.put(parsed, state.prepared.request, state.prepared.request_len,
                     state.prepared.response, state.prepared.response_len,
                     state.prepared.generation, state.prepared.committed_ms,
                     state.prepared.is_static, state.prepared.validity_ms)) {
    return ClientCommitResult::REJECT;
  }

  state.last_commit_sequence = header.sequence_number;
  state.last_commit_generation = header.cache_generation;
  client_clear_prepared(state);
  return ClientCommitResult::ACK_COMMITTED;
}

inline void client_apply_abort(ClientProtocolState& state,
                               uint64_t sequence_number) {
  if (state.prepared_sequence == sequence_number) client_clear_prepared(state);
}

inline bool client_role_change_needs_owner_nudge(ClientRole previous,
                                                 ClientRole current) {
  return previous != current && current != ClientRole::MASTER;
}

inline bool client_bus_action_role_matches(ClientRole current,
                                           ClientRole expected) {
  return current == expected;
}

inline ClientBusDecision client_decide_local_request(
    ClientRole role, bool valid_request, bool matching_cache_fresh,
    bool newest_dynamic_cache_fresh) {
  ClientBusDecision decision;
  decision.report_local_request = valid_request;
  if (valid_request && role == ClientRole::MASTER && matching_cache_fresh) {
    decision.send_master_response = true;
  } else if (role == ClientRole::SLAVE) {
    decision.send_owner_nudge = true;
    decision.inject_observed_transaction = newest_dynamic_cache_fresh;
  } else if (role != ClientRole::MASTER) {
    decision.send_owner_nudge = true;
  }
  return decision;
}

inline bool client_should_periodic_slave_feed(ClientRole role, int64_t now_us,
                                              int64_t next_feed_us) {
  return role == ClientRole::SLAVE && now_us >= next_feed_us;
}

inline bool client_should_owner_heartbeat(ClientRole role,
                                          bool slave_has_fresh_feed,
                                          int64_t now_us,
                                          int64_t next_heartbeat_us) {
  return role != ClientRole::MASTER && !slave_has_fresh_feed &&
         now_us >= next_heartbeat_us;
}

inline bool client_proxy_watchdog_expired(bool connected,
                                          int64_t last_proxy_rx_us,
                                          int64_t now_us,
                                          uint32_t timeout_ms) {
  if (!connected || last_proxy_rx_us <= 0 ||
      timeout_ms == 0 || now_us < last_proxy_rx_us) {
    return false;
  }
  return now_us - last_proxy_rx_us > int64_t(timeout_ms) * 1000LL;
}

struct ClientTcpReconnectBackoff {
  uint8_t failure_streak = 0;
  uint32_t last_delay_ms = 0;
};

inline uint32_t client_tcp_reconnect_backoff_next(
    ClientTcpReconnectBackoff& state, uint32_t base_ms, uint32_t maximum_ms,
    uint32_t jitter_ms, uint32_t entropy) {
  if (maximum_ms < base_ms) maximum_ms = base_ms;
  const uint8_t shift = state.failure_streak > 30 ? 30 : state.failure_streak;
  uint64_t delay = uint64_t(base_ms) << shift;
  if (delay > maximum_ms) delay = maximum_ms;
  if (jitter_ms != 0 && delay < maximum_ms) {
    const uint32_t offset = jitter_ms == UINT32_MAX
                                ? entropy
                                : entropy % (jitter_ms + 1u);
    delay = std::min<uint64_t>(uint64_t(maximum_ms), delay + offset);
  }
  if (state.failure_streak != UINT8_MAX) ++state.failure_streak;
  state.last_delay_ms = static_cast<uint32_t>(delay);
  return state.last_delay_ms;
}

inline void client_tcp_reconnect_backoff_reset(
    ClientTcpReconnectBackoff& state) {
  state = ClientTcpReconnectBackoff{};
}

}  // namespace dtu

#pragma once

#include <cstdint>

namespace dtu {

enum class ReadyDiagnosticResult : uint8_t {
  NONE = 0,
  ACCEPTED,
  DUPLICATE,
  WRONG_SESSION,
  NO_PENDING_TRANSACTION,
  SEQUENCE_MISMATCH,
  GENERATION_MISMATCH,
};

inline const char* ready_diagnostic_result_name(ReadyDiagnosticResult result) {
  switch (result) {
    case ReadyDiagnosticResult::ACCEPTED:
      return "accepted";
    case ReadyDiagnosticResult::DUPLICATE:
      return "duplicate";
    case ReadyDiagnosticResult::WRONG_SESSION:
      return "wrong_session";
    case ReadyDiagnosticResult::NO_PENDING_TRANSACTION:
      return "no_pending";
    case ReadyDiagnosticResult::SEQUENCE_MISMATCH:
      return "sequence_mismatch";
    case ReadyDiagnosticResult::GENERATION_MISMATCH:
      return "generation_mismatch";
    case ReadyDiagnosticResult::NONE:
    default:
      return "none";
  }
}

enum class ClientTcpDisconnectReason : uint8_t {
  NONE = 0,
  PEER_CLOSED,
  RECEIVE_ERROR,
  PROXY_WATCHDOG,
  LOCAL_REPORT_SEND_FAILED,
  STATUS_SEND_FAILED,
  HELLO_SEND_FAILED,
  NETWORK_DOWN,
};

inline const char* client_tcp_disconnect_reason_name(
    ClientTcpDisconnectReason reason) {
  switch (reason) {
    case ClientTcpDisconnectReason::PEER_CLOSED:
      return "peer_closed";
    case ClientTcpDisconnectReason::RECEIVE_ERROR:
      return "receive_error";
    case ClientTcpDisconnectReason::PROXY_WATCHDOG:
      return "proxy_watchdog";
    case ClientTcpDisconnectReason::LOCAL_REPORT_SEND_FAILED:
      return "local_report_send_failed";
    case ClientTcpDisconnectReason::STATUS_SEND_FAILED:
      return "status_send_failed";
    case ClientTcpDisconnectReason::HELLO_SEND_FAILED:
      return "hello_send_failed";
    case ClientTcpDisconnectReason::NETWORK_DOWN:
      return "network_down";
    case ClientTcpDisconnectReason::NONE:
    default:
      return "none";
  }
}

struct ProxyCacheProtocolDiagnostics {
  uint64_t prepare_send_attempt_count = 0;
  uint64_t prepare_send_failure_count = 0;
  uint64_t last_prepare_sequence = 0;
  uint64_t last_prepare_generation = 0;
  uint64_t last_prepare_send_ms = 0;
  uint32_t last_prepare_attempt_count = 0;
  bool last_prepare_send_ok = false;
  uint64_t ready_received_count = 0;
  uint64_t ready_accepted_count = 0;
  uint64_t ready_ignored_count = 0;
  uint64_t last_ready_sequence = 0;
  uint64_t last_ready_generation = 0;
  uint64_t last_ready_received_ms = 0;
  uint32_t last_ready_latency_ms = 0;
  uint32_t max_ready_latency_ms = 0;
  ReadyDiagnosticResult last_ready_result = ReadyDiagnosticResult::NONE;
};

enum class ProxySocketCloseReason : uint8_t {
  NONE = 0,
  PEER_CLOSED,
  RECEIVE_ERROR,
  LIVENESS_TIMEOUT,
  TRANSACTION_FAILURE,
  RESYNC_FAILURE,
  WIFI_SCAN_TIMEOUT,
  HANDSHAKE_SEND_FAILED,
  PROTOCOL_REJECTED,
};

inline const char* proxy_socket_close_reason_name(ProxySocketCloseReason reason) {
  switch (reason) {
    case ProxySocketCloseReason::PEER_CLOSED:
      return "peer_closed";
    case ProxySocketCloseReason::RECEIVE_ERROR:
      return "receive_error";
    case ProxySocketCloseReason::LIVENESS_TIMEOUT:
      return "liveness_timeout";
    case ProxySocketCloseReason::TRANSACTION_FAILURE:
      return "transaction_failure";
    case ProxySocketCloseReason::RESYNC_FAILURE:
      return "resync_failure";
    case ProxySocketCloseReason::WIFI_SCAN_TIMEOUT:
      return "wifi_scan_timeout";
    case ProxySocketCloseReason::HANDSHAKE_SEND_FAILED:
      return "handshake_send_failed";
    case ProxySocketCloseReason::PROTOCOL_REJECTED:
      return "protocol_rejected";
    case ProxySocketCloseReason::NONE:
    default:
      return "none";
  }
}

inline void proxy_diag_note_prepare_send(
    ProxyCacheProtocolDiagnostics& diag, uint64_t sequence,
    uint64_t generation, uint64_t now_ms, bool success) {
  ++diag.prepare_send_attempt_count;
  if (!success) ++diag.prepare_send_failure_count;
  if (diag.last_prepare_sequence == sequence &&
      diag.last_prepare_generation == generation) {
    ++diag.last_prepare_attempt_count;
  } else {
    diag.last_prepare_attempt_count = 1;
  }
  diag.last_prepare_sequence = sequence;
  diag.last_prepare_generation = generation;
  diag.last_prepare_send_ms = now_ms;
  diag.last_prepare_send_ok = success;
}

inline void proxy_diag_note_ready(
    ProxyCacheProtocolDiagnostics& diag, uint64_t sequence,
    uint64_t generation, uint64_t now_ms, ReadyDiagnosticResult result,
    uint32_t latency_ms) {
  ++diag.ready_received_count;
  if (result == ReadyDiagnosticResult::ACCEPTED ||
      result == ReadyDiagnosticResult::DUPLICATE) {
    ++diag.ready_accepted_count;
  } else {
    ++diag.ready_ignored_count;
  }
  diag.last_ready_sequence = sequence;
  diag.last_ready_generation = generation;
  diag.last_ready_received_ms = now_ms;
  diag.last_ready_latency_ms = latency_ms;
  if (latency_ms > diag.max_ready_latency_ms) {
    diag.max_ready_latency_ms = latency_ms;
  }
  diag.last_ready_result = result;
}

}  // namespace dtu

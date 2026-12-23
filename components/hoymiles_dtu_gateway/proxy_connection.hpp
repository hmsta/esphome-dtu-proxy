#pragma once

#include <cstddef>
#include <cstdint>

#include "dtu_presence.hpp"

#include "../hoymiles_dtu_common/dtu_cache.hpp"
#include "../hoymiles_dtu_common/dtu_client_policy.hpp"
#include "../hoymiles_dtu_common/dtu_protocol.hpp"
#include "../hoymiles_dtu_common/dtu_transaction_diagnostics.hpp"

class ProxyConnection {
 public:
  ProxyConnection(const dtu::DtuPresence& presence, const char* id, const char* host, uint16_t port)
      : presence_(presence), gateway_id_(id), proxy_host_(host), proxy_port_(port) {}
  void init();
  void start();
  bool control_session_active() const;
  dtu::ClientRole role() const;
  bool committed_cache_for(const dtu::ModbusRequest& request,
                           dtu::CacheEntry& out) const;
  bool newest_dynamic_cache(dtu::CacheEntry& out) const;
  bool report_local_request(const uint8_t* request, size_t request_len);
  bool begin_bus_action(dtu::ClientRole expected_role);
  void end_bus_action();
  void set_network_ready(bool ready);
  struct Snapshot {
    bool active;
    dtu::ClientRole role;
    dtu::CacheStats cache;
    uint64_t sessions;
    int64_t receive_age_us;  // -1 until the active session has a receive timestamp
  };
  bool try_snapshot(Snapshot& out) const;

 private:
  static void task_trampoline(void* arg);
  void task();
  void wait_before_reconnect(bool count_failure);
  bool connect_socket();
  void close_socket(
      dtu::ClientTcpDisconnectReason reason =
          dtu::ClientTcpDisconnectReason::NONE,
      int32_t error = 0);
  bool send_message(dtu::MessageType type, uint64_t sequence,
                    uint64_t generation, const std::vector<uint8_t>& payload,
                    int32_t* error = nullptr);
  bool send_hello(int32_t& send_error);
  bool send_status(int32_t& send_error);
  bool send_next_local_request_report(int32_t& send_error);
  bool proxy_watchdog_expired() const;
  void handle_message(const dtu::Message& msg);
  void handle_prepare(const dtu::Message& msg);
  void handle_commit(const dtu::Message& msg);

  struct LocalRequestReport {
    uint8_t length = 0;
    uint8_t bytes[dtu::kModbusRequestLength] = {};
  };

  mutable void* mutex_ = nullptr;
  mutable void* send_mutex_ = nullptr;
  mutable void* bus_role_mutex_ = nullptr;
  mutable void* local_request_queue_ = nullptr;
  int sock_ = -1;
  uint32_t socket_epoch_ = 0;
  bool connected_ = false;
  const dtu::DtuPresence& presence_;
  const char* const gateway_id_;
  const char* const proxy_host_;
  const uint16_t proxy_port_;
  bool presence_status_enabled_ = false;
  bool control_session_active_ = false;
  bool network_ready_ = false;
  int64_t last_proxy_rx_us_ = 0;
  dtu::ClientTcpReconnectBackoff tcp_reconnect_backoff_;
  uint64_t tcp_session_successes_ = 0;
  dtu::ClientProtocolState protocol_;
  dtu::FixedCacheStore committed_;
};

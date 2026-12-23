#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "app_config.hpp"
#include "../hoymiles_dtu_common/dtu_proxy_policy.hpp"

namespace dtu {

// This is a reporting view. It never reserves a slot or changes an election.
struct GatewaySnapshot {
  char id[kProxyGatewayIdLength]{};
  bool connected{};
  bool healthy{};
  bool synchronized{};
  bool resyncing{};
  uint64_t last_ack_ms{};
  uint32_t prepare_timeouts{};
  uint32_t commit_timeouts{};
  uint64_t master_attempts{};

  int64_t ack_age_ms(uint64_t now) const {
    if (!connected || !synchronized || !last_ack_ms || last_ack_ms > now) return -1;
    return static_cast<int64_t>(now - last_ack_ms);
  }
};

// The original DTUP counters are cumulative by slot. Capture an offset when
// a different ID takes the slot. Never reset or write the coordinator's state.
struct GatewayCounterOrigin {
  char id[kProxyGatewayIdLength]{};
  uint32_t prepare{};
  uint32_t commit{};
  uint64_t attempts{};

  template<class Slot>
  void observe(const char *name, const Slot &slot) {
    if (proxy_gateway_id_equals(id, name)) return;
    proxy_copy_gateway_id(id, name);
    prepare = slot.prepare_timeouts;
    commit = slot.commit_timeouts;
    attempts = slot.master_attempts;
  }

  template<class Slot>
  void copy(const Slot &slot, GatewaySnapshot &out) const {
    out.prepare_timeouts = slot.prepare_timeouts - prepare;
    out.commit_timeouts = slot.commit_timeouts - commit;
    out.master_attempts = slot.master_attempts - attempts;
  }
};

struct FleetHealth {
  bool healthy{};
  uint8_t missing{};
  uint8_t unexpected{};
  const GatewaySnapshot *members[app_config::kMaxClients]{};
};

struct FleetSnapshot {
  GatewaySnapshot gateways[app_config::kMaxClients]{};
  char master[kProxyGatewayIdLength]{};
  bool confirmed{};
  bool network_transition{};
  uint8_t connected{};
  uint8_t healthy_count{};
  uint8_t synced{};

  // Resolve names only after releasing the coordinator lock. Slot order changes
  // across boots and a disconnected slot can be reused by another ID.
  FleetHealth assess(const char *const *expected, size_t count) const {
    FleetHealth result;
    if (count > app_config::kMaxClients) return result;
    result.healthy = master[0] && connected && healthy_count == connected && synced == connected;
    if (!count) {
      for (const auto &gateway : gateways)
        if (gateway.id[0] && !gateway.connected) result.healthy = false;
      return result;
    }
    for (const auto &gateway : gateways) {
      if (!gateway.connected) continue;
      size_t i = 0;
      while (i < count && !proxy_gateway_id_equals(gateway.id, expected[i])) ++i;
      if (i == count || result.members[i] != nullptr)
        ++result.unexpected;
      else
        result.members[i] = &gateway;
    }
    for (size_t i = 0; i < count; ++i)
      if (!result.members[i]) ++result.missing;
    result.healthy &= !result.missing && !result.unexpected;
    return result;
  }
};

}  // namespace dtu

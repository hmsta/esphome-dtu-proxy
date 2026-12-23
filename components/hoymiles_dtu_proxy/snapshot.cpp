#include "client_coordinator.hpp"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"

bool ClientCoordinator::try_snapshot(Snapshot &out) const {
  auto lock = static_cast<SemaphoreHandle_t>(mutex_);
  if (xSemaphoreTake(lock, 0) != pdTRUE) return false;

  out.sampled_ms = now_ms();
  out.generation = cache_generation_;
  out.entries = cache_.size();
  const auto address = meter_address_;
  const dtu::ModbusRequest keys[] = {
      {address, dtu::kReadHoldingRegisters, 0x2006, 44},
      {address, dtu::kReadHoldingRegisters, 0x101e, 18},
  };
  out.meter_count = 0;
  for (const auto &key : keys) {
    if (const auto *entry = cache_.find(key)) out.meter[out.meter_count++] = *entry;
  }
  out.master[0] = 0;
  out.connected = out.healthy_count = out.synced = 0;
  unsigned masters = 0;
  out.confirmed = false;
  out.network_transition = dtu::proxy_network_transition_active(network_transition_, out.sampled_ms);
  for (size_t i = 0; i < app_config::kMaxClients; ++i) {
    const auto &c = clients_[i];
    auto &g = out.gateways[i];
    std::memcpy(g.id, c.gateway_id, sizeof(g.id));
    g.connected = c.connected;
    g.healthy = c.healthy;
    g.synchronized = c.cache_synchronized;
    g.resyncing = c.resyncing;
    g.last_ack_ms = c.last_cache_ack_ms;
    counter_origins_[i].copy(c, g);
    if (!c.gateway_id[0]) continue;
    out.connected += c.connected;
    out.healthy_count += c.connected && c.healthy;
    out.synced += c.connected && c.cache_synchronized;
    if (c.connected && c.role == dtu::ClientRole::MASTER) {
      ++masters;
      std::memcpy(out.master, c.gateway_id, sizeof(out.master));
      out.confirmed = c.master_dtu_confirmed;
    }
  }
  xSemaphoreGive(lock);
  if (masters != 1) {
    out.master[0] = 0;
    out.confirmed = false;
  }
  return true;
}

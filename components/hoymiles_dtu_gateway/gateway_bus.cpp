#include "hoymiles_dtu_gateway.h"
#include "app_config.hpp"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

namespace esphome::hoymiles_dtu_gateway {

void DtuGateway::rs485_task() {
  uint8_t request[dtu::kModbusRequestLength] = {};
  size_t request_len = 0;
  int64_t next_slave_feed_us = 0;
  int64_t next_owner_heartbeat_us = 0;
  dtu::ClientRole last_role = dtu::ClientRole::UNKNOWN;

  auto send_owner_nudge_guarded = [this]() {
    if (!app_config::kOwnerNudgeEnabled) return;
    rs485_.send_owner_nudge();
    vTaskDelay(pdMS_TO_TICKS(app_config::kOwnerNudgeGuardMs));
  };

  for (uint8_t i = 0; i < app_config::kOwnerNudgeStartupCount; ++i) {
    send_owner_nudge_guarded();
  }
  next_owner_heartbeat_us = esp_timer_get_time() +
                            int64_t(app_config::kOwnerNudgeHeartbeatMs) * 1000;

  while (true) {
    dtu::ClientRole role = proxy_.role();
    if (dtu::client_role_change_needs_owner_nudge(last_role, role)) {
      if (proxy_.begin_bus_action(role)) {
        send_owner_nudge_guarded();
        proxy_.end_bus_action();
      }
    }
    if (role != last_role) {
      last_role = role;
      next_slave_feed_us = 0;
      next_owner_heartbeat_us = esp_timer_get_time() +
                                int64_t(app_config::kOwnerNudgeHeartbeatMs) * 1000;
    }

    if (rs485_.read_request(request, sizeof(request), request_len,
                            app_config::kLocalRequestPollMs)) {
      dtu::ModbusRequest parsed;
      const bool valid_request =
          dtu::parse_request_any_slave(request, request_len, parsed) ==
          dtu::ModbusStatus::OK;

      dtu::CacheEntry matching_cache;
      bool matching_cache_fresh = false;
      const uint64_t now = uint64_t(esp_timer_get_time() / 1000);
      if (valid_request && proxy_.committed_cache_for(parsed, matching_cache)) {
        matching_cache_fresh = dtu::cache_entry_fresh(matching_cache, now);
      }

      role = proxy_.role();
      if (valid_request) rs485_.presence.note_request(parsed.slave_id, role, esp_timer_get_time());
      dtu::CacheEntry newest_cache;
      bool newest_dynamic_fresh = false;
      if (role == dtu::ClientRole::SLAVE) {
        newest_dynamic_fresh = proxy_.newest_dynamic_cache(newest_cache);
      }

      const dtu::ClientBusDecision decision = dtu::client_decide_local_request(
          role, valid_request, matching_cache_fresh, newest_dynamic_fresh);
      if (decision.send_master_response) {
        if (proxy_.begin_bus_action(dtu::ClientRole::MASTER)) {
          rs485_.send_response(matching_cache.response, matching_cache.response_len);
          proxy_.end_bus_action();
        }
      }
      if (decision.send_owner_nudge || decision.inject_observed_transaction) {
        if (proxy_.begin_bus_action(dtu::ClientRole::SLAVE)) {
          if (decision.send_owner_nudge) send_owner_nudge_guarded();
          if (decision.inject_observed_transaction) {
            rs485_.send_observed_transaction(newest_cache.request,
                                             newest_cache.request_len,
                                             newest_cache.response,
                                             newest_cache.response_len);
          }
          proxy_.end_bus_action();
        }
      }
      if (decision.report_local_request) {
        proxy_.report_local_request(request, request_len);
      }
    }

    role = proxy_.role();
    const int64_t now_us = esp_timer_get_time();
    if (dtu::client_should_periodic_slave_feed(role, now_us,
                                               next_slave_feed_us)) {
      if (proxy_.begin_bus_action(dtu::ClientRole::SLAVE)) {
        dtu::CacheEntry cache;
        if (proxy_.newest_dynamic_cache(cache)) {
          rs485_.send_observed_transaction(cache.request, cache.request_len,
                                           cache.response, cache.response_len);
        }
        proxy_.end_bus_action();
      }
      next_slave_feed_us = esp_timer_get_time() +
                           int64_t(app_config::kSlaveFeedIntervalMs) * 1000;
    }

    dtu::CacheEntry hold_cache;
    const bool slave_has_fresh_feed =
        role == dtu::ClientRole::SLAVE && proxy_.newest_dynamic_cache(hold_cache);
    rs485_.presence.service(esp_timer_get_time(), role, slave_has_fresh_feed,
                            next_slave_feed_us, next_owner_heartbeat_us, [this]() {
      if (!proxy_.begin_bus_action(dtu::ClientRole::SLAVE)) return dtu::DtuPresence::Send::BUSY;
      const auto result = proxy_.control_session_active() ? rs485_.try_probe()
                                                         : dtu::DtuPresence::Send::BUSY;
      proxy_.end_bus_action();
      return result;
    });
    if (dtu::client_should_owner_heartbeat(role, slave_has_fresh_feed,
                                           esp_timer_get_time(),
                                           next_owner_heartbeat_us)) {
      if (proxy_.begin_bus_action(role)) {
        send_owner_nudge_guarded();
        proxy_.end_bus_action();
      }
      next_owner_heartbeat_us = esp_timer_get_time() +
                                int64_t(app_config::kOwnerNudgeHeartbeatMs) * 1000;
    }
  }
}

}  // namespace esphome::hoymiles_dtu_gateway

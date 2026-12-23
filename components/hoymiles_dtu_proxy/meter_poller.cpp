#include "meter_poller.hpp"

#include <cstring>
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "event_log.hpp"
#include "esp_log.h"

namespace {
const char* TAG = "proxy_app";
constexpr size_t kNoStaticJob = size_t(-1);
constexpr uint32_t kStaticRetryBaseMs = 10000;
constexpr uint32_t kStaticRetryMaxMs = 300000;

struct MeterPollJob {
  uint16_t start_register;
  uint16_t register_count;
};

const MeterPollJob kStaticPollJobs[] = {
    {0x0003, 0x0001},
    {0x0000, 0x0001},
    {0x0001, 0x0001},
    {0x0006, 0x0001},
};

uint64_t g_static_retry_after_ms[sizeof(kStaticPollJobs) / sizeof(kStaticPollJobs[0])] = {};
uint8_t g_static_failures[sizeof(kStaticPollJobs) / sizeof(kStaticPollJobs[0])] = {};

void record_static_result(size_t index, bool ok, uint64_t now_ms) {
  if (index >= sizeof(kStaticPollJobs) / sizeof(kStaticPollJobs[0])) return;
  if (ok) {
    g_static_failures[index] = 0;
    g_static_retry_after_ms[index] = 0;
    return;
  }
  if (g_static_failures[index] < 6) ++g_static_failures[index];
  uint32_t delay_ms = kStaticRetryBaseMs;
  for (uint8_t i = 1; i < g_static_failures[index]; ++i) {
    delay_ms = std::min<uint32_t>(delay_ms * 2u, kStaticRetryMaxMs);
  }
  g_static_retry_after_ms[index] = now_ms + delay_ms;
}

bool next_poll_request(ClientCoordinator& coordinator, uint8_t* request,
                       uint16_t& request_len, bool& is_static,
                       size_t& static_job_index) {
  static_job_index = kNoStaticJob;
  const uint64_t now = uint64_t(esp_timer_get_time() / 1000);
  const uint8_t meter_slave_id = coordinator.meter_address();
  for (size_t i = 0; i < sizeof(kStaticPollJobs) / sizeof(kStaticPollJobs[0]); ++i) {
    const auto& job = kStaticPollJobs[i];
    if (g_static_retry_after_ms[i] != 0 && now < g_static_retry_after_ms[i]) continue;
    uint8_t job_request[dtu::kModbusRequestLength] = {};
    if (!dtu::build_read_holding_request(meter_slave_id, job.start_register,
                                         job.register_count, job_request)) {
      continue;
    }
    dtu::ModbusRequest parsed;
    if (dtu::parse_request(job_request, sizeof(job_request), parsed,
                           meter_slave_id) !=
        dtu::ModbusStatus::OK) {
      continue;
    }
    if (!coordinator.has_cache_entry(parsed)) {
      std::memcpy(request, job_request, sizeof(job_request));
      request_len = sizeof(job_request);
      is_static = true;
      static_job_index = i;
      return true;
    }
  }

  for (uint8_t attempt = 0; attempt < app_config::kMaxLearnedMasterRequests; ++attempt) {
    if (!coordinator.get_active_master_request(request, request_len)) break;
    dtu::ModbusRequest parsed;
    if (dtu::parse_request(request, request_len, parsed, meter_slave_id) !=
        dtu::ModbusStatus::OK) {
      continue;
    }
    is_static = dtu::proxy_learned_meter_request_is_static(parsed);
    if (is_static && coordinator.has_cache_entry(parsed)) continue;
    return true;
  }

  if (!dtu::build_read_holding_request(
          meter_slave_id, app_config::kKnownMeterStartRegister,
          app_config::kKnownMeterRegisterCount, request)) {
    request_len = 0;
    return false;
  }
  request_len = dtu::kModbusRequestLength;
  is_static = false;
  return true;
}

}  // namespace

void MeterPoller::run() {
  uint8_t request[dtu::kModbusRequestLength] = {};
  uint16_t request_len = 0;
  uint8_t response[dtu::kMaxModbusFrameLength] = {};
  uint64_t last_failure_log_ms = 0;

  while (true) {
    bool is_static = false;
    size_t static_job_index = kNoStaticJob;
    if (!next_poll_request(coordinator_, request, request_len, is_static,
                           static_job_index)) {
      ESP_LOGE(TAG, "cannot build configured meter request");
      g_events.add("error", "meter", "cannot build configured meter request");
      vTaskDelay(pdMS_TO_TICKS(app_config::kMeterPollIntervalMs));
      continue;
    }

    dtu::ModbusRequest parsed;
    dtu::ModbusStatus req_status =
        dtu::parse_request_any_slave(request, request_len, parsed);
    if (req_status != dtu::ModbusStatus::OK) {
      ESP_LOGW(TAG, "active request invalid");
      g_events.add("warn", "meter", "active request invalid");
      vTaskDelay(pdMS_TO_TICKS(app_config::kMeterPollIntervalMs));
      continue;
    }

    size_t response_len = 0;
    const uint64_t now = uint64_t(esp_timer_get_time() / 1000);
    dtu::ModbusValueDiagnostic value_diagnostic;
    dtu::ModbusStatus meter_status = dtu::ModbusStatus::TOO_SHORT;
#if defined(DTU_PROXY_BENCH_HEAP_STRESS) && DTU_PROXY_BENCH_HEAP_STRESS
    // Exercise the real cache transaction path without requiring a meter on
    // the heap-stress bench. Zero-valued registers are structurally valid for
    // every request shape used by the proxy.
    response_len = 3u + size_t(parsed.register_count) * 2u + 2u;
    if (response_len <= sizeof(response) && parsed.register_count <= 125u) {
      std::memset(response, 0, response_len);
      response[0] = parsed.slave_id;
      response[1] = parsed.function;
      response[2] = static_cast<uint8_t>(parsed.register_count * 2u);
      const uint16_t crc = dtu::modbus_crc16(response, response_len - 2u);
      response[response_len - 2u] = static_cast<uint8_t>(crc & 0xffu);
      response[response_len - 1u] = static_cast<uint8_t>(crc >> 8u);
      meter_status = dtu::ModbusStatus::OK;
    }
#else
    meter_status =
        meter_.query(request, request_len, response, sizeof(response),
                     response_len, app_config::kMeterResponseTimeoutMs,
                     &value_diagnostic);
#endif
    if (meter_status == dtu::ModbusStatus::OK) {
      const uint32_t validity_ms =
          is_static ? 0 : app_config::kCacheValiditySeconds * 1000u;
      const bool committed = coordinator_.commit_meter_sample(
          parsed, request, request_len, response, uint16_t(response_len), now,
          is_static, validity_ms);
      if (static_job_index != kNoStaticJob) {
        record_static_result(static_job_index, committed, now);
      }
    } else {
      if (static_job_index != kNoStaticJob) {
        record_static_result(static_job_index, false, now);
      }
      const bool has_value_diagnostic =
          value_diagnostic.value_index >= 0 &&
          (meter_status == dtu::ModbusStatus::OUT_OF_RANGE_VALUE ||
           meter_status == dtu::ModbusStatus::NON_FINITE_VALUE);
      if (has_value_diagnostic) {
        ESP_LOGW(TAG,
                 "meter query rejected status=%u field=%s index=%d raw=%g value=%g%s",
                 unsigned(meter_status),
                 dtu::known_wide_value_name(value_diagnostic.value_index),
                 static_cast<int>(value_diagnostic.value_index),
                 value_diagnostic.raw_value, value_diagnostic.value,
                 dtu::known_wide_value_unit(value_diagnostic.value_index));
      } else {
        ESP_LOGW(TAG, "meter query failed status=%u", unsigned(meter_status));
      }
      const uint64_t log_interval_ms = uint64_t(app_config::kMeterFailureLogIntervalSeconds) * 1000u;
      if (now - last_failure_log_ms >= log_interval_ms || last_failure_log_ms == 0) {
        if (meter_status == dtu::ModbusStatus::OUT_OF_RANGE_VALUE &&
            value_diagnostic.value_index >= 0 &&
            value_diagnostic.has_range) {
          g_events.addf(
              "warn", "meter",
              "0x%04x/%u out of range %s[%d]: raw=%g value=%g%s range=%g..%g%s",
              parsed.start_register, parsed.register_count,
              dtu::known_wide_value_name(value_diagnostic.value_index),
              static_cast<int>(value_diagnostic.value_index),
              value_diagnostic.raw_value, value_diagnostic.value,
              dtu::known_wide_value_unit(value_diagnostic.value_index),
              value_diagnostic.minimum, value_diagnostic.maximum,
              dtu::known_wide_value_unit(value_diagnostic.value_index));
        } else if (meter_status == dtu::ModbusStatus::NON_FINITE_VALUE &&
                   value_diagnostic.value_index >= 0) {
          g_events.addf(
              "warn", "meter", "0x%04x/%u non-finite %s[%d]: raw=%g",
              parsed.start_register, parsed.register_count,
              dtu::known_wide_value_name(value_diagnostic.value_index),
              static_cast<int>(value_diagnostic.value_index),
              value_diagnostic.raw_value);
        } else {
          g_events.addf("warn", "meter",
                        "query failed status=%u for 0x%04x/%u",
                        unsigned(meter_status), parsed.start_register,
                        parsed.register_count);
        }
        last_failure_log_ms = now;
      }
    }

    vTaskDelay(pdMS_TO_TICKS(app_config::kMeterPollIntervalMs));
  }
}

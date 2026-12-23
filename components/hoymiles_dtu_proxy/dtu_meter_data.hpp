#pragma once

#include <cstddef>
#include <cstdint>

#include "../hoymiles_dtu_common/dtu_cache.hpp"

namespace dtu {

struct MeterPowerData {
  int32_t phase_total_power = 0;
  int32_t phase_a_power = 0;
  int32_t phase_b_power = 0;
  int32_t phase_c_power = 0;
  int32_t power_factor_total = 0;
  int32_t voltage_phase_a = 0;
  int32_t voltage_phase_b = 0;
  int32_t voltage_phase_c = 0;
  int32_t current_phase_a = 0;
  int32_t current_phase_b = 0;
  int32_t current_phase_c = 0;
  int32_t power_factor_phase_a = 0;
  int32_t power_factor_phase_b = 0;
  int32_t power_factor_phase_c = 0;
};

struct MeterEnergyData {
  uint64_t total_exported_wh = 0;
  uint64_t phase_a_exported_wh = 0;
  uint64_t phase_b_exported_wh = 0;
  uint64_t phase_c_exported_wh = 0;
  uint64_t total_imported_wh = 0;
  uint64_t phase_a_imported_wh = 0;
  uint64_t phase_b_imported_wh = 0;
  uint64_t phase_c_imported_wh = 0;
};

struct MeterDataSummary {
  bool power_available = false;
  bool energy_available = false;
  MeterPowerData power;
  MeterEnergyData energy;

  bool any_available() const { return power_available || energy_available; }
};

MeterDataSummary summarize_meter_data(const CacheEntry* entries, size_t count,
                                      uint64_t now_ms);

}  // namespace dtu

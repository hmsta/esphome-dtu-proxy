#include "dtu_meter_data.hpp"

#include <cmath>
#include <cstring>

namespace dtu {
namespace {

constexpr uint16_t kPowerStartRegister = 0x2006;
constexpr uint16_t kPowerRegisterCount = 0x002c;
constexpr uint16_t kEnergyStartRegister = 0x101e;
constexpr uint16_t kEnergyRegisterCount = 0x0012;
constexpr double kMaxExactJsonInteger = 9007199254740991.0;

float read_be_float(const uint8_t* p) {
  const uint32_t raw = (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) |
                       (uint32_t(p[2]) << 8) | uint32_t(p[3]);
  float value = 0.0f;
  std::memcpy(&value, &raw, sizeof(value));
  return value;
}

int32_t round_i32(float value) {
  return static_cast<int32_t>(value >= 0.0f ? value + 0.5f : value - 0.5f);
}

bool entry_matches(const CacheEntry& entry, uint16_t start_register,
                   uint16_t register_count, uint64_t now_ms) {
  return entry.valid && !entry.is_static && cache_entry_fresh(entry, now_ms) &&
         entry.key.function == kReadHoldingRegisters &&
         entry.key.start_register == start_register &&
         entry.key.register_count == register_count;
}

ModbusRequest request_from_entry(const CacheEntry& entry) {
  return ModbusRequest{entry.key.slave_id, entry.key.function,
                       entry.key.start_register, entry.key.register_count};
}

bool decode_power(const CacheEntry& entry, MeterPowerData& out) {
  constexpr size_t kValueCount = 22;
  constexpr size_t kExpectedLength = 3 + kValueCount * sizeof(float) + 2;
  if (entry.response_len != kExpectedLength ||
      validate_response(entry.response, entry.response_len,
                        request_from_entry(entry)) != ModbusStatus::OK) {
    return false;
  }

  float values[kValueCount] = {};
  for (size_t i = 0; i < kValueCount; ++i) {
    values[i] = read_be_float(entry.response + 3 + i * sizeof(float));
  }

  out.phase_total_power = round_i32(values[6] / 10.0f);
  out.phase_a_power = round_i32(values[7] / 10.0f);
  out.phase_b_power = round_i32(values[8] / 10.0f);
  out.phase_c_power = round_i32(values[9] / 10.0f);
  out.power_factor_total = round_i32(values[18]);
  out.voltage_phase_a = round_i32(values[0] * 10.0f);
  out.voltage_phase_b = round_i32(values[1] * 10.0f);
  out.voltage_phase_c = round_i32(values[2] * 10.0f);
  out.current_phase_a = round_i32(values[3]);
  out.current_phase_b = round_i32(values[4]);
  out.current_phase_c = round_i32(values[5]);
  out.power_factor_phase_a = round_i32(values[19]);
  out.power_factor_phase_b = round_i32(values[20]);
  out.power_factor_phase_c = round_i32(values[21]);
  return true;
}

bool energy_kwh_to_wh(float value, uint64_t& out) {
  if (!std::isfinite(value) || value < 0.0f) return false;
  const double wh = static_cast<double>(value) * 1000.0;
  if (!std::isfinite(wh) || wh > kMaxExactJsonInteger) return false;
  out = static_cast<uint64_t>(std::floor(wh + 0.5));
  return true;
}

bool decode_energy(const CacheEntry& entry, MeterEnergyData& out) {
  constexpr size_t kValueCount = 9;
  constexpr size_t kExpectedLength = 3 + kValueCount * sizeof(float) + 2;
  if (entry.response_len != kExpectedLength ||
      validate_response(entry.response, entry.response_len,
                        request_from_entry(entry)) != ModbusStatus::OK) {
    return false;
  }

  float values[kValueCount] = {};
  for (size_t i = 0; i < kValueCount; ++i) {
    values[i] = read_be_float(entry.response + 3 + i * sizeof(float));
  }

  return energy_kwh_to_wh(values[0], out.total_exported_wh) &&
         energy_kwh_to_wh(values[1], out.phase_a_exported_wh) &&
         energy_kwh_to_wh(values[2], out.phase_b_exported_wh) &&
         energy_kwh_to_wh(values[3], out.phase_c_exported_wh) &&
         energy_kwh_to_wh(values[5], out.total_imported_wh) &&
         energy_kwh_to_wh(values[6], out.phase_a_imported_wh) &&
         energy_kwh_to_wh(values[7], out.phase_b_imported_wh) &&
         energy_kwh_to_wh(values[8], out.phase_c_imported_wh);
}

}  // namespace

MeterDataSummary summarize_meter_data(const CacheEntry* entries, size_t count,
                                      uint64_t now_ms) {
  MeterDataSummary summary;
  if (entries == nullptr) return summary;

  uint64_t power_generation = 0;
  uint64_t energy_generation = 0;
  for (size_t i = 0; i < count; ++i) {
    const CacheEntry& entry = entries[i];
    if (entry_matches(entry, kPowerStartRegister, kPowerRegisterCount, now_ms) &&
        (!summary.power_available || entry.generation > power_generation)) {
      MeterPowerData decoded;
      if (decode_power(entry, decoded)) {
        summary.power = decoded;
        summary.power_available = true;
        power_generation = entry.generation;
      }
    }
    if (entry_matches(entry, kEnergyStartRegister, kEnergyRegisterCount, now_ms) &&
        (!summary.energy_available || entry.generation > energy_generation)) {
      MeterEnergyData decoded;
      if (decode_energy(entry, decoded)) {
        summary.energy = decoded;
        summary.energy_available = true;
        energy_generation = entry.generation;
      }
    }
  }
  return summary;
}

}  // namespace dtu

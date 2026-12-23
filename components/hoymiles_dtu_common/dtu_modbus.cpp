#include "dtu_modbus.hpp"

#include <cmath>
#include <cstring>
#include <limits>

namespace {

float read_be_float(const uint8_t* data) {
  const uint32_t raw = (uint32_t(data[0]) << 24) |
                       (uint32_t(data[1]) << 16) |
                       (uint32_t(data[2]) << 8) | uint32_t(data[3]);
  float value = 0.0f;
  std::memcpy(&value, &raw, sizeof(value));
  return value;
}

bool outside(float value, float minimum, float maximum) {
  return value < minimum || value > maximum;
}

void set_value_diagnostic(dtu::ModbusValueDiagnostic* diagnostic,
                          size_t value_index, float raw_value, float scale,
                          float minimum, float maximum, bool has_range) {
  if (diagnostic == nullptr) return;
  diagnostic->value_index = static_cast<int16_t>(value_index);
  diagnostic->raw_value = raw_value;
  diagnostic->value = raw_value * scale;
  diagnostic->minimum = minimum;
  diagnostic->maximum = maximum;
  diagnostic->has_range = has_range;
}

}  // namespace

namespace dtu {

namespace {

ModbusStatus parse_request_impl(const uint8_t* data, size_t len,
                                ModbusRequest& request,
                                bool enforce_expected_slave,
                                uint8_t expected_slave) {
  if (len < kModbusRequestLength) return ModbusStatus::TOO_SHORT;
  if (len != kModbusRequestLength) return ModbusStatus::TOO_LONG;
  if (!modbus_crc_ok(data, len)) return ModbusStatus::BAD_CRC;
  if ((enforce_expected_slave && data[0] != expected_slave) ||
      (!enforce_expected_slave && !meter_slave_id_valid(data[0]))) {
    return ModbusStatus::WRONG_SLAVE;
  }
  if (data[1] != kReadHoldingRegisters) return ModbusStatus::WRONG_FUNCTION;

  request.slave_id = data[0];
  request.function = data[1];
  request.start_register = (uint16_t(data[2]) << 8) | uint16_t(data[3]);
  request.register_count = (uint16_t(data[4]) << 8) | uint16_t(data[5]);
  const uint32_t expected_byte_count_u32 = uint32_t(request.register_count) * 2u;
  if (request.register_count == 0 || expected_byte_count_u32 > 255u ||
      size_t(3 + expected_byte_count_u32 + 2) > kMaxModbusFrameLength) {
    return ModbusStatus::BYTE_COUNT_MISMATCH;
  }
  return ModbusStatus::OK;
}

}  // namespace

uint16_t modbus_crc16(const uint8_t* data, size_t len) {
  uint16_t crc = 0xffff;
  for (size_t pos = 0; pos < len; ++pos) {
    crc ^= uint16_t(data[pos]);
    for (int bit = 0; bit < 8; ++bit) {
      if ((crc & 0x0001) != 0) {
        crc >>= 1;
        crc ^= 0xa001;
      } else {
        crc >>= 1;
      }
    }
  }
  return crc;
}

bool modbus_crc_ok(const uint8_t* data, size_t len) {
  if (len < 3) return false;
  const uint16_t expected = modbus_crc16(data, len - 2);
  const uint16_t actual = uint16_t(data[len - 2]) | (uint16_t(data[len - 1]) << 8);
  return expected == actual;
}

void append_modbus_crc(std::vector<uint8_t>& frame) {
  const uint16_t crc = modbus_crc16(frame.data(), frame.size());
  frame.push_back(uint8_t(crc));
  frame.push_back(uint8_t(crc >> 8));
}

bool meter_slave_id_valid(uint8_t slave_id) {
  return slave_id >= kMinMeterSlaveId && slave_id <= kMaxMeterSlaveId;
}

bool build_read_holding_request(uint8_t slave_id, uint16_t start_register,
                                uint16_t register_count,
                                uint8_t request[kModbusRequestLength]) {
  const uint32_t byte_count = uint32_t(register_count) * 2u;
  if (request == nullptr || !meter_slave_id_valid(slave_id) ||
      register_count == 0 || byte_count > 255u ||
      3u + byte_count + 2u > kMaxModbusFrameLength) {
    return false;
  }
  request[0] = slave_id;
  request[1] = kReadHoldingRegisters;
  request[2] = uint8_t(start_register >> 8);
  request[3] = uint8_t(start_register);
  request[4] = uint8_t(register_count >> 8);
  request[5] = uint8_t(register_count);
  const uint16_t crc = modbus_crc16(request, kModbusRequestLength - 2);
  request[6] = uint8_t(crc);
  request[7] = uint8_t(crc >> 8);
  return true;
}

uint32_t modbus_rtu_tx_timeout_ms(size_t frame_length, uint32_t baud_rate,
                                  uint8_t bits_per_character,
                                  uint32_t margin_ms) {
  if (frame_length == 0 || baud_rate == 0 || bits_per_character == 0) return 0;

  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  const uint64_t length = static_cast<uint64_t>(frame_length);
  if (length > kMax / bits_per_character) {
    return std::numeric_limits<uint32_t>::max();
  }
  const uint64_t bit_count = length * bits_per_character;
  if (bit_count > (kMax - (baud_rate - 1u)) / 1000u) {
    return std::numeric_limits<uint32_t>::max();
  }
  const uint64_t wire_time_ms =
      (bit_count * 1000u + baud_rate - 1u) / baud_rate;
  constexpr uint32_t kMaxTimeout = std::numeric_limits<uint32_t>::max();
  if (wire_time_ms >= kMaxTimeout || margin_ms > kMaxTimeout - wire_time_ms) {
    return kMaxTimeout;
  }
  return static_cast<uint32_t>(wire_time_ms) + margin_ms;
}

ModbusStatus parse_request(const uint8_t* data, size_t len,
                           ModbusRequest& request, uint8_t expected_slave) {
  return parse_request_impl(data, len, request, true, expected_slave);
}

ModbusStatus parse_request_any_slave(const uint8_t* data, size_t len,
                                     ModbusRequest& request) {
  return parse_request_impl(data, len, request, false, 0);
}

ModbusStatus validate_response(const uint8_t* data, size_t len,
                               const ModbusRequest& request,
                               ModbusValueDiagnostic* diagnostic) {
  if (diagnostic != nullptr) *diagnostic = {};
  if (len < 5) return ModbusStatus::TOO_SHORT;
  if (len > kMaxModbusFrameLength) return ModbusStatus::TOO_LONG;
  if (!modbus_crc_ok(data, len)) return ModbusStatus::BAD_CRC;
  if (data[0] != request.slave_id) return ModbusStatus::WRONG_SLAVE;
  if ((data[1] & 0x80) != 0) return ModbusStatus::EXCEPTION_RESPONSE;
  if (data[1] != request.function) return ModbusStatus::WRONG_FUNCTION;

  const uint32_t expected_byte_count_u32 = uint32_t(request.register_count) * 2u;
  if (request.register_count == 0 || expected_byte_count_u32 > 255u ||
      size_t(3 + expected_byte_count_u32 + 2) > kMaxModbusFrameLength) {
    return ModbusStatus::BYTE_COUNT_MISMATCH;
  }
  const uint8_t expected_byte_count = uint8_t(expected_byte_count_u32);
  if (data[2] != expected_byte_count) {
    return ModbusStatus::BYTE_COUNT_MISMATCH;
  }
  if (len != size_t(3 + expected_byte_count_u32 + 2)) {
    return ModbusStatus::BYTE_COUNT_MISMATCH;
  }
  if (contains_int32_min_sentinel(data, len, request)) {
    return ModbusStatus::SENTINEL_VALUE;
  }
  return validate_known_wide_values(data, len, request, diagnostic);
}

size_t expected_modbus_response_length(const ModbusRequest& request,
                                       const uint8_t* partial_response,
                                       size_t partial_response_len) {
  if (partial_response != nullptr && partial_response_len >= 2 &&
      partial_response[0] == request.slave_id &&
      partial_response[1] == uint8_t(request.function | 0x80u)) {
    return 5;
  }

  const uint32_t byte_count = uint32_t(request.register_count) * 2u;
  const uint32_t frame_length = 3u + byte_count + 2u;
  if (request.register_count == 0 || byte_count > 255u ||
      frame_length > kMaxModbusFrameLength) {
    return 0;
  }
  return static_cast<size_t>(frame_length);
}

bool is_known_wide_power_read(const ModbusRequest& request) {
  return meter_slave_id_valid(request.slave_id) &&
         request.function == kReadHoldingRegisters &&
         request.start_register == 0x2006 && request.register_count == 0x002c;
}

bool is_known_current_energy_read(const ModbusRequest& request) {
  return meter_slave_id_valid(request.slave_id) &&
         request.function == kReadHoldingRegisters &&
         request.start_register == 0x101e && request.register_count == 0x0012;
}

bool is_known_dynamic_meter_read(const ModbusRequest& request) {
  return is_known_wide_power_read(request) ||
         is_known_current_energy_read(request);
}

bool contains_int32_min_sentinel(const uint8_t* response, size_t len,
                                 const ModbusRequest& request) {
  if (!is_known_wide_power_read(request) || len < 9) return false;
  const size_t data_start = 3;
  const size_t data_end = len - 2;
  for (size_t offset = data_start; offset + 4 <= data_end; offset += 4) {
    if (response[offset] == 0x80 && response[offset + 1] == 0x00 &&
        response[offset + 2] == 0x00 && response[offset + 3] == 0x00) {
      return true;
    }
  }
  return false;
}

ModbusStatus validate_known_wide_values(const uint8_t* response, size_t len,
                                         const ModbusRequest& request,
                                         ModbusValueDiagnostic* diagnostic) {
  if (diagnostic != nullptr) *diagnostic = {};
  if (!is_known_wide_power_read(request)) return ModbusStatus::OK;
  constexpr size_t kValueCount = 22;
  constexpr size_t kExpectedLength = 3 + kValueCount * sizeof(float) + 2;
  if (response == nullptr || len != kExpectedLength) {
    return ModbusStatus::BYTE_COUNT_MISMATCH;
  }

  float values[kValueCount] = {};
  for (size_t i = 0; i < kValueCount; ++i) {
    values[i] = read_be_float(response + 3 + i * sizeof(float));
    if (!std::isfinite(values[i])) {
      set_value_diagnostic(diagnostic, i, values[i], 1.0f, 0.0f, 0.0f,
                           false);
      return ModbusStatus::NON_FINITE_VALUE;
    }
  }

  for (size_t i = 0; i < 3; ++i) {
    if (outside(values[i], 0.0f, 3000.0f)) {
      set_value_diagnostic(diagnostic, i, values[i], 0.1f, 0.0f, 300.0f,
                           true);
      return ModbusStatus::OUT_OF_RANGE_VALUE;
    }
  }
  for (size_t i = 3; i < 6; ++i) {
    if (outside(values[i], 0.0f, 1000000.0f)) {
      set_value_diagnostic(diagnostic, i, values[i], 0.001f, 0.0f, 1000.0f,
                           true);
      return ModbusStatus::OUT_OF_RANGE_VALUE;
    }
  }
  if (std::fabs(values[6]) > 3000000.0f) {
    set_value_diagnostic(diagnostic, 6, values[6], 0.1f, -300000.0f,
                         300000.0f, true);
    return ModbusStatus::OUT_OF_RANGE_VALUE;
  }
  for (size_t i = 7; i < 10; ++i) {
    if (std::fabs(values[i]) > 2500000.0f) {
      set_value_diagnostic(diagnostic, i, values[i], 0.1f, -250000.0f,
                           250000.0f, true);
      return ModbusStatus::OUT_OF_RANGE_VALUE;
    }
  }
  for (size_t i = 18; i < 22; ++i) {
    if (std::fabs(values[i]) > 1100.0f) {
      set_value_diagnostic(diagnostic, i, values[i], 1.0f, -1100.0f,
                           1100.0f, true);
      return ModbusStatus::OUT_OF_RANGE_VALUE;
    }
  }
  return ModbusStatus::OK;
}

const char* known_wide_value_name(int16_t value_index) {
  static const char* names[] = {
      "voltage_a",          "voltage_b",          "voltage_c",
      "current_a",          "current_b",          "current_c",
      "total_active_power", "phase_a_active_power", "phase_b_active_power",
      "phase_c_active_power"};
  if (value_index >= 0 && value_index < static_cast<int16_t>(sizeof(names) / sizeof(names[0]))) {
    return names[value_index];
  }
  switch (value_index) {
    case 18: return "total_power_factor";
    case 19: return "phase_a_power_factor";
    case 20: return "phase_b_power_factor";
    case 21: return "phase_c_power_factor";
    default: return "unmapped";
  }
}

const char* known_wide_value_unit(int16_t value_index) {
  if (value_index >= 0 && value_index <= 2) return "V";
  if (value_index >= 3 && value_index <= 5) return "A";
  if (value_index >= 6 && value_index <= 9) return "W";
  if (value_index >= 18 && value_index <= 21) return "permille";
  return "raw";
}

bool ModbusRequestStreamDecoder::push(
    const uint8_t* data, size_t len,
    uint8_t request[kModbusRequestLength]) {
  for (size_t i = 0; i < len; ++i) {
    if (buffered_ == kBufferCapacity) {
      std::memmove(buffer_, buffer_ + 1, kBufferCapacity - 1);
      --buffered_;
    }
    buffer_[buffered_++] = data[i];
  }

  for (size_t offset = 0; offset + kModbusRequestLength <= buffered_;
       ++offset) {
    ModbusRequest parsed;
    if (parse_request_any_slave(buffer_ + offset, kModbusRequestLength, parsed) !=
        ModbusStatus::OK) {
      continue;
    }
    std::memcpy(request, buffer_ + offset, kModbusRequestLength);
    const size_t consumed = offset + kModbusRequestLength;
    buffered_ -= consumed;
    if (buffered_ > 0) {
      std::memmove(buffer_, buffer_ + consumed, buffered_);
    }
    return true;
  }

  if (buffered_ >= kModbusRequestLength) {
    constexpr size_t kRetainedPrefix = kModbusRequestLength - 1;
    std::memmove(buffer_, buffer_ + buffered_ - kRetainedPrefix,
                 kRetainedPrefix);
    buffered_ = kRetainedPrefix;
  }
  return false;
}

void ModbusRequestStreamDecoder::reset() {
  buffered_ = 0;
}

}  // namespace dtu

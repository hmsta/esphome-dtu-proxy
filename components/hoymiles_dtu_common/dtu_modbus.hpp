#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace dtu {

constexpr uint8_t kDefaultMeterSlaveId = 0x1e;
constexpr uint8_t kMinMeterSlaveId = 1;
constexpr uint8_t kMaxMeterSlaveId = 247;
constexpr uint8_t kReadHoldingRegisters = 0x03;
constexpr size_t kModbusRequestLength = 8;
constexpr size_t kMaxModbusFrameLength = 256;

struct ModbusRequest {
  uint8_t slave_id = 0;
  uint8_t function = 0;
  uint16_t start_register = 0;
  uint16_t register_count = 0;
};

enum class ModbusStatus {
  OK,
  TOO_SHORT,
  TOO_LONG,
  BAD_CRC,
  WRONG_SLAVE,
  WRONG_FUNCTION,
  EXCEPTION_RESPONSE,
  BYTE_COUNT_MISMATCH,
  SENTINEL_VALUE,
  NON_FINITE_VALUE,
  OUT_OF_RANGE_VALUE,
};

struct ModbusValueDiagnostic {
  int16_t value_index = -1;
  float raw_value = 0.0f;
  float value = 0.0f;
  float minimum = 0.0f;
  float maximum = 0.0f;
  bool has_range = false;
};

uint16_t modbus_crc16(const uint8_t* data, size_t len);
bool modbus_crc_ok(const uint8_t* data, size_t len);
void append_modbus_crc(std::vector<uint8_t>& frame);
bool meter_slave_id_valid(uint8_t slave_id);
bool build_read_holding_request(uint8_t slave_id, uint16_t start_register,
                                uint16_t register_count,
                                uint8_t request[kModbusRequestLength]);

uint32_t modbus_rtu_tx_timeout_ms(size_t frame_length, uint32_t baud_rate,
                                  uint8_t bits_per_character = 10,
                                  uint32_t margin_ms = 50);

ModbusStatus parse_request(const uint8_t* data, size_t len,
                           ModbusRequest& request,
                           uint8_t expected_slave = kDefaultMeterSlaveId);
ModbusStatus parse_request_any_slave(const uint8_t* data, size_t len,
                                     ModbusRequest& request);

ModbusStatus validate_response(const uint8_t* data, size_t len,
                               const ModbusRequest& request,
                               ModbusValueDiagnostic* diagnostic = nullptr);
size_t expected_modbus_response_length(const ModbusRequest& request,
                                       const uint8_t* partial_response,
                                       size_t partial_response_len);

bool is_known_wide_power_read(const ModbusRequest& request);
bool is_known_current_energy_read(const ModbusRequest& request);
bool is_known_dynamic_meter_read(const ModbusRequest& request);
bool contains_int32_min_sentinel(const uint8_t* response, size_t len,
                                 const ModbusRequest& request);
ModbusStatus validate_known_wide_values(const uint8_t* response, size_t len,
                                         const ModbusRequest& request,
                                         ModbusValueDiagnostic* diagnostic = nullptr);
const char* known_wide_value_name(int16_t value_index);
const char* known_wide_value_unit(int16_t value_index);

class ModbusRequestStreamDecoder {
 public:
  bool push(const uint8_t* data, size_t len,
            uint8_t request[kModbusRequestLength]);
  void reset();
  size_t buffered() const { return buffered_; }

 private:
  static constexpr size_t kBufferCapacity = kModbusRequestLength * 2;
  uint8_t buffer_[kBufferCapacity] = {};
  size_t buffered_ = 0;
};

}  // namespace dtu

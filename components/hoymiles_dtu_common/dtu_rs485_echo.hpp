#pragma once

#include <cstddef>
#include <cstdint>

#include "dtu_modbus.hpp"

namespace dtu {

class Rs485TxEchoFilter {
 public:
  static constexpr size_t kMaxExpectedLength = kMaxModbusFrameLength;

  bool expect(const uint8_t* data, size_t len, int64_t deadline_us);
  bool process(const uint8_t* data, size_t len, int64_t now_us,
               uint8_t* output, size_t output_capacity, size_t& output_len);
  bool expire(int64_t now_us, uint8_t* output, size_t output_capacity,
              size_t& output_len);
  void reset();

  bool active() const { return expected_len_ != 0; }
  size_t matched_length() const { return matched_len_; }

 private:
  uint8_t expected_[kMaxExpectedLength] = {};
  size_t expected_len_ = 0;
  size_t matched_len_ = 0;
  int64_t deadline_us_ = 0;
};

}  // namespace dtu

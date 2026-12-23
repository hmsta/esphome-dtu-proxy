#include "dtu_rs485_echo.hpp"

#include <cstring>

namespace dtu {

bool Rs485TxEchoFilter::expect(const uint8_t* data, size_t len,
                               int64_t deadline_us) {
  if (active() || data == nullptr || len == 0 ||
      len > kMaxExpectedLength || deadline_us <= 0) {
    return false;
  }
  std::memcpy(expected_, data, len);
  expected_len_ = len;
  matched_len_ = 0;
  deadline_us_ = deadline_us;
  return true;
}

bool Rs485TxEchoFilter::process(const uint8_t* data, size_t len,
                                int64_t now_us, uint8_t* output,
                                size_t output_capacity, size_t& output_len) {
  output_len = 0;
  if (len > 0 && (data == nullptr || output == nullptr)) return false;

  size_t required = 0;
  size_t simulated_match = matched_len_;
  bool simulated_active = active();
  if (simulated_active && now_us > deadline_us_) {
    required += simulated_match;
    simulated_match = 0;
    simulated_active = false;
  }
  for (size_t i = 0; i < len; ++i) {
    if (!simulated_active) {
      required += len - i;
      break;
    }
    if (data[i] == expected_[simulated_match]) {
      ++simulated_match;
      if (simulated_match == expected_len_) {
        simulated_match = 0;
        simulated_active = false;
      }
      continue;
    }
    required += simulated_match + (len - i);
    break;
  }
  if (required > output_capacity) return false;

  if (active() && now_us > deadline_us_) {
    if (matched_len_ > 0) {
      std::memcpy(output + output_len, expected_, matched_len_);
      output_len += matched_len_;
    }
    reset();
  }
  for (size_t i = 0; i < len; ++i) {
    if (!active()) {
      std::memcpy(output + output_len, data + i, len - i);
      output_len += len - i;
      break;
    }
    if (data[i] == expected_[matched_len_]) {
      ++matched_len_;
      if (matched_len_ == expected_len_) reset();
      continue;
    }
    if (matched_len_ > 0) {
      std::memcpy(output + output_len, expected_, matched_len_);
      output_len += matched_len_;
    }
    reset();
    std::memcpy(output + output_len, data + i, len - i);
    output_len += len - i;
    break;
  }
  return true;
}

bool Rs485TxEchoFilter::expire(int64_t now_us, uint8_t* output,
                               size_t output_capacity, size_t& output_len) {
  output_len = 0;
  if (!active() || now_us <= deadline_us_) return true;
  if (matched_len_ > output_capacity ||
      (matched_len_ > 0 && output == nullptr)) {
    return false;
  }
  if (matched_len_ > 0) {
    std::memcpy(output, expected_, matched_len_);
    output_len = matched_len_;
  }
  reset();
  return true;
}

void Rs485TxEchoFilter::reset() {
  expected_len_ = 0;
  matched_len_ = 0;
  deadline_us_ = 0;
}

}  // namespace dtu

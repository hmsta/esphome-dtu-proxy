#include "dtu_protocol.hpp"

#include <algorithm>
#include <cstring>

namespace dtu {
namespace {

uint32_t read_u32_raw_be(const uint8_t* p) {
  return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) |
         (uint32_t(p[2]) << 8) | uint32_t(p[3]);
}

uint64_t read_u64_raw_be(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v = (v << 8) | p[i];
  }
  return v;
}

}  // namespace

uint32_t crc32_ieee(const uint8_t* data, size_t len) {
  uint32_t crc = 0xffffffffu;
  for (size_t i = 0; i < len; ++i) {
    crc ^= data[i];
    for (int bit = 0; bit < 8; ++bit) {
      const uint32_t mask = (crc & 1u) ? 0xedb88320u : 0u;
      crc = (crc >> 1) ^ mask;
    }
  }
  return ~crc;
}

uint32_t crc32_ieee(const std::vector<uint8_t>& data) {
  return crc32_ieee(data.data(), data.size());
}

void append_u16_be(std::vector<uint8_t>& out, uint16_t value) {
  out.push_back(uint8_t(value >> 8));
  out.push_back(uint8_t(value));
}

void append_u32_be(std::vector<uint8_t>& out, uint32_t value) {
  out.push_back(uint8_t(value >> 24));
  out.push_back(uint8_t(value >> 16));
  out.push_back(uint8_t(value >> 8));
  out.push_back(uint8_t(value));
}

void append_u64_be(std::vector<uint8_t>& out, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    out.push_back(uint8_t(value >> shift));
  }
}

bool read_u16_be(const uint8_t* data, size_t len, size_t offset, uint16_t& out) {
  if (offset + 2 > len) return false;
  out = (uint16_t(data[offset]) << 8) | uint16_t(data[offset + 1]);
  return true;
}

bool read_u32_be(const uint8_t* data, size_t len, size_t offset, uint32_t& out) {
  if (offset + 4 > len) return false;
  out = read_u32_raw_be(data + offset);
  return true;
}

bool read_u64_be(const uint8_t* data, size_t len, size_t offset, uint64_t& out) {
  if (offset + 8 > len) return false;
  out = read_u64_raw_be(data + offset);
  return true;
}

std::vector<uint8_t> encode_message(const Message& msg) {
  std::vector<uint8_t> out;
  out.reserve(kProtocolHeaderLength + msg.payload.size() + 4);

  append_u32_be(out, kProtocolMagic);
  out.push_back(kProtocolVersion);
  out.push_back(static_cast<uint8_t>(msg.header.type));
  append_u16_be(out, kProtocolHeaderLength);
  append_u32_be(out, uint32_t(msg.payload.size()));
  append_u64_be(out, msg.header.session_id);
  append_u64_be(out, msg.header.sequence_number);
  append_u64_be(out, msg.header.cache_generation);
  append_u32_be(out, 0);

  const uint32_t header_crc = crc32_ieee(out.data(), out.size());
  out[kProtocolHeaderLength - 4] = uint8_t(header_crc >> 24);
  out[kProtocolHeaderLength - 3] = uint8_t(header_crc >> 16);
  out[kProtocolHeaderLength - 2] = uint8_t(header_crc >> 8);
  out[kProtocolHeaderLength - 1] = uint8_t(header_crc);

  out.insert(out.end(), msg.payload.begin(), msg.payload.end());
  append_u32_be(out, crc32_ieee(msg.payload));
  return out;
}

DecodeStatus try_decode_message(const uint8_t* data, size_t len, Message& msg,
                                size_t& consumed, size_t max_payload) {
  consumed = 0;
  if (len < kProtocolHeaderLength) return DecodeStatus::NEED_MORE;

  uint32_t magic = 0;
  uint16_t header_len = 0;
  uint32_t payload_len = 0;
  read_u32_be(data, len, 0, magic);
  if (magic != kProtocolMagic) return DecodeStatus::BAD_MAGIC;
  if (data[4] != kProtocolVersion) return DecodeStatus::BAD_VERSION;
  read_u16_be(data, len, 6, header_len);
  if (header_len != kProtocolHeaderLength) return DecodeStatus::BAD_HEADER_LENGTH;
  read_u32_be(data, len, 8, payload_len);
  if (payload_len > max_payload) return DecodeStatus::BAD_PAYLOAD_LENGTH;

  uint8_t header[kProtocolHeaderLength];
  std::memcpy(header, data, sizeof(header));
  header[kProtocolHeaderLength - 4] = 0;
  header[kProtocolHeaderLength - 3] = 0;
  header[kProtocolHeaderLength - 2] = 0;
  header[kProtocolHeaderLength - 1] = 0;

  uint32_t expected_header_crc = 0;
  read_u32_be(data, len, kProtocolHeaderLength - 4, expected_header_crc);
  if (crc32_ieee(header, sizeof(header)) != expected_header_crc) {
    return DecodeStatus::BAD_HEADER_CRC;
  }

  const size_t total_len = kProtocolHeaderLength + payload_len + 4;
  if (len < total_len) return DecodeStatus::NEED_MORE;

  uint32_t expected_payload_crc = 0;
  read_u32_be(data, len, kProtocolHeaderLength + payload_len,
              expected_payload_crc);
  const uint8_t* payload = data + kProtocolHeaderLength;
  if (crc32_ieee(payload, payload_len) != expected_payload_crc) {
    return DecodeStatus::BAD_PAYLOAD_CRC;
  }

  msg.header.version = data[4];
  msg.header.type = static_cast<MessageType>(data[5]);
  msg.header.payload_length = payload_len;
  read_u64_be(data, len, 12, msg.header.session_id);
  read_u64_be(data, len, 20, msg.header.sequence_number);
  read_u64_be(data, len, 28, msg.header.cache_generation);
  msg.payload.assign(payload, payload + payload_len);
  consumed = total_len;
  return DecodeStatus::OK;
}

StreamDecoder::StreamDecoder(size_t max_payload) : max_payload_(max_payload) {}

DecodeStatus StreamDecoder::push(const uint8_t* data, size_t len, Message& msg) {
  if (data != nullptr && len > 0) {
    buffer_.insert(buffer_.end(), data, data + len);
  }
  size_t consumed = 0;
  DecodeStatus status =
      try_decode_message(buffer_.data(), buffer_.size(), msg, consumed,
                         max_payload_);
  if (status == DecodeStatus::OK) {
    buffer_.erase(buffer_.begin(), buffer_.begin() + consumed);
  } else if (status != DecodeStatus::NEED_MORE) {
    reset();
  } else if (buffer_.size() > kProtocolHeaderLength + max_payload_ + 4) {
    reset();
    return DecodeStatus::BAD_PAYLOAD_LENGTH;
  }
  return status;
}

void StreamDecoder::reset() { buffer_.clear(); }

std::vector<uint8_t> make_role_payload(ClientRole role) {
  return {static_cast<uint8_t>(role)};
}

bool parse_role_payload(const std::vector<uint8_t>& payload, ClientRole& role) {
  if (payload.size() != 1) return false;
  const uint8_t raw = payload[0];
  if (raw != static_cast<uint8_t>(ClientRole::MASTER) &&
      raw != static_cast<uint8_t>(ClientRole::SLAVE)) {
    return false;
  }
  role = static_cast<ClientRole>(raw);
  return true;
}

std::vector<uint8_t> make_cache_payload(const uint8_t* request, uint16_t request_len,
                                        const uint8_t* response,
                                        uint16_t response_len,
                                        bool is_static,
                                        uint32_t validity_ms) {
  std::vector<uint8_t> payload;
  payload.reserve(10 + request_len + response_len);
  append_u16_be(payload, request_len);
  append_u16_be(payload, response_len);
  payload.push_back(is_static ? 1 : 0);
  payload.push_back(0);
  append_u32_be(payload, validity_ms);
  payload.insert(payload.end(), request, request + request_len);
  payload.insert(payload.end(), response, response + response_len);
  return payload;
}

bool parse_cache_payload(const std::vector<uint8_t>& payload,
                         std::vector<uint8_t>& request,
                         std::vector<uint8_t>& response,
                         bool& is_static,
                         uint32_t& validity_ms) {
  uint16_t request_len = 0;
  uint16_t response_len = 0;
  if (!read_u16_be(payload.data(), payload.size(), 0, request_len) ||
      !read_u16_be(payload.data(), payload.size(), 2, response_len) ||
      !read_u32_be(payload.data(), payload.size(), 6, validity_ms)) {
    return false;
  }
  is_static = payload.size() >= 5 && payload[4] != 0;
  if (payload.size() != size_t(10 + request_len + response_len)) return false;
  request.assign(payload.begin() + 10, payload.begin() + 10 + request_len);
  response.assign(payload.begin() + 10 + request_len, payload.end());
  return true;
}


std::vector<uint8_t> make_wifi_status_payload(int8_t connected_rssi,
                                               const int8_t* scan_rssi,
                                               uint8_t scan_count,
                                               uint32_t proxy_watchdog_timeout_ms,
                                               const bool* slave_present) {
  std::vector<uint8_t> payload;
  payload.reserve(11);
  if (scan_count > 3) scan_count = 3;
  payload.push_back(proxy_watchdog_timeout_ms == 0 ? 1 : 2);
  payload.push_back(static_cast<uint8_t>(connected_rssi));
  payload.push_back(scan_count);
  for (uint8_t i = 0; i < scan_count; ++i) {
    payload.push_back(static_cast<uint8_t>(scan_rssi[i]));
  }
  if (proxy_watchdog_timeout_ms != 0) {
    append_u32_be(payload, proxy_watchdog_timeout_ms);
    if (slave_present != nullptr) {
      payload[0] = kPresenceStatusVersion;
      payload.push_back(*slave_present ? 1 : 0);
    }
  }
  return payload;
}

bool parse_wifi_status_payload(const std::vector<uint8_t>& payload,
                               int8_t& connected_rssi,
                               int8_t scan_rssi[3],
                               uint8_t& scan_count,
                               uint32_t* proxy_watchdog_timeout_ms,
                               uint8_t* status_version,
                               bool* slave_present) {
  scan_count = 0;
  scan_rssi[0] = scan_rssi[1] = scan_rssi[2] = 0;
  if (proxy_watchdog_timeout_ms != nullptr) *proxy_watchdog_timeout_ms = 0;
  if (status_version != nullptr) *status_version = 0;
  if (slave_present != nullptr) *slave_present = false;
  if (payload.size() < 3) return false;
  const uint8_t version = payload[0];
  const bool presence = version == kPresenceStatusVersion;
  if (version != 1 && version != 2 && !presence) return false;
  scan_count = payload[2];
  const size_t expected_size = 3 + scan_count + (version >= 2 ? 4 : 0) + presence;
  if (scan_count > 3 || payload.size() != expected_size) return false;
  if (presence) {
    if (payload.back() > 1) return false;
    if (slave_present != nullptr) *slave_present = payload.back() != 0;
  }
  connected_rssi = static_cast<int8_t>(payload[1]);
  for (uint8_t i = 0; i < scan_count; ++i) {
    scan_rssi[i] = static_cast<int8_t>(payload[3 + i]);
  }
  if (version >= 2 && proxy_watchdog_timeout_ms != nullptr) {
    const size_t offset = 3 + scan_count;
    if (!read_u32_be(payload.data(), payload.size(), offset,
                     *proxy_watchdog_timeout_ms)) {
      return false;
    }
  }
  if (status_version != nullptr) *status_version = version;
  return true;
}


std::vector<uint8_t> make_wifi_roaming_start_payload(uint16_t grace_seconds) {
  std::vector<uint8_t> payload;
  payload.reserve(2);
  append_u16_be(payload, grace_seconds);
  return payload;
}

bool parse_wifi_roaming_start_payload(const std::vector<uint8_t>& payload,
                                      uint16_t& grace_seconds) {
  return read_u16_be(payload.data(), payload.size(), 0, grace_seconds) &&
         payload.size() == 2;
}

}  // namespace dtu

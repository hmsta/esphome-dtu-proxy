#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace dtu {

constexpr uint32_t kProtocolMagic = 0x44545550;  // DTUP
constexpr uint8_t kProtocolVersion = 1;
constexpr uint16_t kProtocolHeaderLength = 40;
constexpr size_t kMaxPayloadLength = 4096;
constexpr size_t kControlProtocolMaxPayloadLength = 512;

enum class MessageType : uint8_t {
  HELLO = 0x01,
  HELLO_ACK = 0x02,
  TIME_SYNC_REQUEST = 0x10,
  TIME_SYNC_RESPONSE = 0x11,
  ROLE_SET = 0x20,
  PREPARE_CACHE = 0x30,
  READY = 0x31,
  PREPARE_REJECT = 0x32,
  COMMIT_CACHE = 0x40,
  COMMIT_ACK = 0x41,
  COMMIT_REJECT = 0x42,
  ABORT = 0x50,
  LOCAL_REQUEST_REPORT = 0x60,
  STATUS = 0x61,
  EVENT = 0x62,
  WIFI_ROAMING_START = 0x63,
  WIFI_SCAN_REQUEST = 0x64,
  WIFI_SCAN_GRANTED = 0x65,
  WIFI_SCAN_COMPLETE = 0x66,
  WIFI_SCAN_DEFERRED = 0x67,
  ERROR = 0x7e,
};

enum class ClientRole : uint8_t {
  UNKNOWN = 0,
  MASTER = 1,
  SLAVE = 2,
};

enum class DecodeStatus {
  NEED_MORE,
  OK,
  BAD_MAGIC,
  BAD_VERSION,
  BAD_HEADER_LENGTH,
  BAD_HEADER_CRC,
  BAD_PAYLOAD_LENGTH,
  BAD_PAYLOAD_CRC,
};

struct MessageHeader {
  uint8_t version = kProtocolVersion;
  MessageType type = MessageType::ERROR;
  uint32_t payload_length = 0;
  uint64_t session_id = 0;
  uint64_t sequence_number = 0;
  uint64_t cache_generation = 0;
};

struct Message {
  MessageHeader header;
  std::vector<uint8_t> payload;
};

uint32_t crc32_ieee(const uint8_t* data, size_t len);
uint32_t crc32_ieee(const std::vector<uint8_t>& data);

void append_u16_be(std::vector<uint8_t>& out, uint16_t value);
void append_u32_be(std::vector<uint8_t>& out, uint32_t value);
void append_u64_be(std::vector<uint8_t>& out, uint64_t value);
bool read_u16_be(const uint8_t* data, size_t len, size_t offset, uint16_t& out);
bool read_u32_be(const uint8_t* data, size_t len, size_t offset, uint32_t& out);
bool read_u64_be(const uint8_t* data, size_t len, size_t offset, uint64_t& out);

std::vector<uint8_t> encode_message(const Message& msg);
DecodeStatus try_decode_message(const uint8_t* data, size_t len, Message& msg,
                                size_t& consumed,
                                size_t max_payload = kMaxPayloadLength);

class StreamDecoder {
 public:
  explicit StreamDecoder(size_t max_payload = kMaxPayloadLength);

  DecodeStatus push(const uint8_t* data, size_t len, Message& msg);
  void reset();
  size_t buffered() const { return buffer_.size(); }

 private:
  size_t max_payload_;
  std::vector<uint8_t> buffer_;
};

std::vector<uint8_t> make_role_payload(ClientRole role);
bool parse_role_payload(const std::vector<uint8_t>& payload, ClientRole& role);

std::vector<uint8_t> make_cache_payload(const uint8_t* request, uint16_t request_len,
                                        const uint8_t* response,
                                        uint16_t response_len,
                                        bool is_static = false,
                                        uint32_t validity_ms = 0);
bool parse_cache_payload(const std::vector<uint8_t>& payload,
                         std::vector<uint8_t>& request,
                         std::vector<uint8_t>& response,
                         bool& is_static,
                         uint32_t& validity_ms);

// HELLO_ACK advertises optional STATUS v3 with a single byte. A gateway
// keeps sending unmodified v2 to older proxies and while it is master.
constexpr uint8_t kPresenceStatusVersion = 3;
std::vector<uint8_t> make_wifi_status_payload(int8_t connected_rssi,
                                               const int8_t* scan_rssi,
                                               uint8_t scan_count,
                                               uint32_t proxy_watchdog_timeout_ms = 0,
                                               const bool* slave_present = nullptr);
bool parse_wifi_status_payload(const std::vector<uint8_t>& payload,
                               int8_t& connected_rssi,
                               int8_t scan_rssi[3],
                               uint8_t& scan_count,
                               uint32_t* proxy_watchdog_timeout_ms = nullptr,
                               uint8_t* status_version = nullptr,
                               bool* slave_present = nullptr);
std::vector<uint8_t> make_wifi_roaming_start_payload(uint16_t grace_seconds);
bool parse_wifi_roaming_start_payload(const std::vector<uint8_t>& payload,
                                      uint16_t& grace_seconds);

}  // namespace dtu

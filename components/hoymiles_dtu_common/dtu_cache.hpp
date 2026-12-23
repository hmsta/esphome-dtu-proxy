#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "dtu_modbus.hpp"

namespace dtu {

constexpr size_t kMaxCacheEntries = 16;
constexpr size_t kMaxCachedResponseLength = kMaxModbusFrameLength;

struct RequestKey {
  uint8_t slave_id = 0;
  uint8_t function = 0;
  uint16_t start_register = 0;
  uint16_t register_count = 0;

  bool operator==(const RequestKey& other) const {
    return slave_id == other.slave_id && function == other.function &&
           start_register == other.start_register &&
           register_count == other.register_count;
  }
};

struct CacheEntry {
  bool valid = false;
  bool is_static = false;
  RequestKey key;
  uint64_t generation = 0;
  uint64_t committed_ms = 0;
  uint32_t validity_ms = 0;
  uint16_t request_len = 0;
  uint8_t request[kModbusRequestLength] = {};
  uint16_t response_len = 0;
  uint8_t response[kMaxCachedResponseLength] = {};
};

struct CacheStats {
  size_t count = 0;
  size_t fresh_count = 0;
  uint64_t newest_generation = 0;
};

class FixedCacheStore {
 public:
  bool put(const ModbusRequest& parsed_request, const uint8_t* request,
           uint16_t request_len, const uint8_t* response,
           uint16_t response_len, uint64_t generation, uint64_t now_ms,
           bool is_static = false, uint32_t validity_ms = 0);

  const CacheEntry* find(const ModbusRequest& request) const;
  CacheEntry* find_mutable(const ModbusRequest& request);
  const CacheEntry* newest() const;
  const CacheEntry* newest_dynamic_fresh(uint64_t now_ms) const;
  CacheStats stats(uint64_t now_ms) const;
  bool copy_entries(CacheEntry* out, size_t capacity, size_t& count) const;
  size_t size() const;
  void clear();

 private:
  int find_index(const RequestKey& key) const;
  int first_free_or_replacement() const;
  CacheEntry entries_[kMaxCacheEntries] = {};
};

RequestKey key_from_request(const ModbusRequest& request);
bool cache_entry_fresh(const CacheEntry& entry, uint64_t now_ms);

}  // namespace dtu

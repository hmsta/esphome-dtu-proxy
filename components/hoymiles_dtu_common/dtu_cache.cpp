#include "dtu_cache.hpp"

namespace dtu {

RequestKey key_from_request(const ModbusRequest& request) {
  return RequestKey{request.slave_id, request.function, request.start_register,
                    request.register_count};
}

bool cache_entry_fresh(const CacheEntry& entry, uint64_t now_ms) {
  if (!entry.valid) return false;
  if (entry.is_static) return true;
  if (entry.validity_ms == 0) return false;
  return now_ms >= entry.committed_ms && now_ms - entry.committed_ms <= entry.validity_ms;
}

bool FixedCacheStore::put(const ModbusRequest& parsed_request,
                          const uint8_t* request, uint16_t request_len,
                          const uint8_t* response, uint16_t response_len,
                          uint64_t generation, uint64_t now_ms,
                          bool is_static, uint32_t validity_ms) {
  if (request_len > kModbusRequestLength ||
      response_len > kMaxCachedResponseLength) {
    return false;
  }

  const RequestKey key = key_from_request(parsed_request);
  int index = find_index(key);
  if (index < 0) index = first_free_or_replacement();
  if (index < 0) return false;

  CacheEntry& entry = entries_[index];
  entry.valid = true;
  entry.is_static = is_static;
  entry.key = key;
  entry.generation = generation;
  entry.committed_ms = now_ms;
  entry.validity_ms = validity_ms;
  entry.request_len = request_len;
  entry.response_len = response_len;
  std::memset(entry.request, 0, sizeof(entry.request));
  std::memset(entry.response, 0, sizeof(entry.response));
  std::memcpy(entry.request, request, request_len);
  std::memcpy(entry.response, response, response_len);
  return true;
}

const CacheEntry* FixedCacheStore::find(const ModbusRequest& request) const {
  const int index = find_index(key_from_request(request));
  return index >= 0 ? &entries_[index] : nullptr;
}

CacheEntry* FixedCacheStore::find_mutable(const ModbusRequest& request) {
  const int index = find_index(key_from_request(request));
  return index >= 0 ? &entries_[index] : nullptr;
}

const CacheEntry* FixedCacheStore::newest() const {
  const CacheEntry* newest_entry = nullptr;
  for (const CacheEntry& entry : entries_) {
    if (!entry.valid) continue;
    if (newest_entry == nullptr || entry.generation > newest_entry->generation) {
      newest_entry = &entry;
    }
  }
  return newest_entry;
}

const CacheEntry* FixedCacheStore::newest_dynamic_fresh(uint64_t now_ms) const {
  const CacheEntry* newest_entry = nullptr;
  for (const CacheEntry& entry : entries_) {
    if (!entry.valid || entry.is_static || !cache_entry_fresh(entry, now_ms)) continue;
    if (newest_entry == nullptr || entry.generation > newest_entry->generation) {
      newest_entry = &entry;
    }
  }
  return newest_entry;
}

CacheStats FixedCacheStore::stats(uint64_t now_ms) const {
  CacheStats result;
  for (const CacheEntry& entry : entries_) {
    if (!entry.valid) continue;
    ++result.count;
    if (cache_entry_fresh(entry, now_ms)) ++result.fresh_count;
    if (entry.generation > result.newest_generation) {
      result.newest_generation = entry.generation;
    }
  }
  return result;
}

bool FixedCacheStore::copy_entries(CacheEntry* out, size_t capacity, size_t& count) const {
  count = 0;
  if (out == nullptr && capacity > 0) return false;
  for (const CacheEntry& entry : entries_) {
    if (!entry.valid) continue;
    if (count >= capacity) return false;
    out[count++] = entry;
  }
  return true;
}

size_t FixedCacheStore::size() const {
  size_t count = 0;
  for (const CacheEntry& entry : entries_) {
    if (entry.valid) ++count;
  }
  return count;
}

void FixedCacheStore::clear() {
  for (CacheEntry& entry : entries_) entry = CacheEntry{};
}

int FixedCacheStore::find_index(const RequestKey& key) const {
  for (size_t i = 0; i < kMaxCacheEntries; ++i) {
    if (entries_[i].valid && entries_[i].key == key) return int(i);
  }
  return -1;
}

int FixedCacheStore::first_free_or_replacement() const {
  int oldest = -1;
  for (size_t i = 0; i < kMaxCacheEntries; ++i) {
    if (!entries_[i].valid) return int(i);
    if (oldest < 0 || entries_[i].generation < entries_[oldest].generation) {
      oldest = int(i);
    }
  }
  return oldest;
}

}  // namespace dtu

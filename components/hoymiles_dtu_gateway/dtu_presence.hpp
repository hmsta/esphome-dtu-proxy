#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "../hoymiles_dtu_common/dtu_protocol.hpp"
#include "../hoymiles_dtu_common/dtu_timing.hpp"

namespace dtu {

// Proprietary Hoymiles serial command, separate from Modbus function 7.
// Use the same four sender bytes as the real-DTU lab check.
constexpr uint8_t kDtuProbe[] = {
    0x7e, 0x07, 0, 0, 0, 0, 'L', 'A', 'B', '1', 0x79, 0x7f};
static_assert((0x07 ^ 'L' ^ 'A' ^ 'B' ^ '1') == 0x79, "probe XOR");

class DtuProbeReply {
 public:
  enum Result { MORE, GOOD, BAD };
  Result push(uint8_t c) {
    if (c == 0x7e) {
      active_ = true;
      escaped_ = false;
      length_ = check_ = 0;
      return MORE;
    }
    if (!active_) return MORE;
    if (c == 0x7f) {
      active_ = false;
      // Some releases return the DTU's ID, others copy the sender's ID.
      if (escaped_ || length_ != sizeof(payload_) || check_ ||
          payload_[0] != 0x87 || payload_[9] != 0x02) return BAD;
      return GOOD;
    }
    if (escaped_) {
      if (c < 0x5d || c > 0x5f) {
        active_ = false;
        return BAD;
      }
      c ^= 0x20;
      escaped_ = false;
    } else if (c == 0x7d) {
      escaped_ = true;
      return MORE;
    }
    if (length_ >= sizeof(payload_)) {
      active_ = false;
      return BAD;
    }
    payload_[length_++] = c;
    check_ ^= c;
    return MORE;
  }
 private:
  bool active_{false}, escaped_{false};
  uint8_t payload_[25]{};
  uint8_t length_{0}, check_{0};
};

// Only the existing UART task owns the timers and decoder. ESPHome reads
// the atomic results without scheduling bus operations.
class DtuPresence {
 public:
  enum class State { ABSENT, PRESENT };
  enum class Send { BUSY, FAILED, SENT };

  void set_intervals(uint32_t present_seconds, uint32_t absent_seconds) {
    present_us_ = int64_t(present_seconds) * 1000000;
    absent_us_ = int64_t(absent_seconds) * 1000000;
  }
  State state() const { return state_.load(); }
  State state(ClientRole role) const {
    return role_.load() == role ? state() : State::ABSENT;
  }
  uint32_t probes() const { return sent_.load(); }
  uint32_t valid_replies() const { return valid_.load(); }
  uint32_t requests() const { return requests_.load(); }
  uint32_t address() const { return address_.load(); }
  const char *result() const { return result_.load(); }

  void note_request(uint8_t address, ClientRole role, int64_t now) {
    change_role(role, now);
    address_.store(address);
    ++requests_;
    if (role == ClientRole::UNKNOWN) return;
    // A spontaneous request is stronger evidence than a pending probe.
    if (deadline_) result_.store("Cancelled");
    deadline_ = 0;
    misses_ = 0;
    state_.store(State::PRESENT);
    if (role == ClientRole::MASTER || !present_us_) {
      activity_deadline_ = now + int64_t(kMasterDtuActivityTimeoutMs) * 1000;
    } else {
      due_ = now + present_us_;
    }
  }

  void observe(const uint8_t *bytes, size_t n, int64_t now) {
    if (!deadline_ || now > deadline_ || good_) return;
    for (size_t i = 0; i < n; ++i) {
      const auto result = decoder_.push(bytes[i]);
      if (result == DtuProbeReply::GOOD) {
        good_ = true;
        break;
      }
      if (result == DtuProbeReply::BAD) invalid_ = true;
    }
  }

  // The UART task starts discovery on the first safe slave gap, including
  // before any dynamic cache is available. Never transmit in an unassigned role.
  template<class Transmit>
  void service(int64_t now, ClientRole role, bool fresh_feed, int64_t next_feed,
               int64_t next_heartbeat, Transmit transmit) {
    change_role(role, now);
    if (role == ClientRole::UNKNOWN) return;
    if (role == ClientRole::MASTER || !present_us_) {
      if (now >= activity_deadline_) state_.store(State::ABSENT);
      return;
    }
    if (deadline_) {
      if (good_) {
        misses_ = 0;
        ++valid_;
        state_.store(State::PRESENT);
        result_.store("Valid 0x87");
      } else if (now < deadline_) {
        return;
      } else {
        note_failure(invalid_ ? "Invalid reply" : "No reply");
      }
      deadline_ = 0;
      due_ = last_sent_ + interval_us();
      return;
    }
    if (now < due_) return;
    // A busy gap is not a missed reply. Expire stale evidence only after
    // three scheduled checks plus two seconds for UART scheduling.
    if (state() == State::PRESENT && now - due_ > (2 - misses_) * present_us_ + 2000000)
      state_.store(State::ABSENT);
    // Leave room for the reply before either a feed or an owner nudge.
    if (next_feed - now < 480000 || (fresh_feed && next_feed - now > 680000) ||
        (!fresh_feed && next_heartbeat - now < 480000)) return;
    const auto sent = transmit();
    if (sent == Send::BUSY) return;
    if (sent == Send::FAILED) {
      note_failure("Transmit error");
      due_ = now + interval_us();
      return;
    }
    last_sent_ = now;
    decoder_ = {};
    invalid_ = good_ = false;
    deadline_ = now + 320000;
    ++sent_;
    result_.store("Waiting for 0x87");
  }

 private:
  int64_t interval_us() const {
    return state() == State::PRESENT ? present_us_ : absent_us_;
  }

  void note_failure(const char *reason) {
    if (misses_ < 3) ++misses_;
    if (misses_ == 3) state_.store(State::ABSENT);
    result_.store(reason);
  }

  void change_role(ClientRole role, int64_t now) {
    if (role == role_.load()) return;
    if (deadline_) result_.store("Cancelled");
    deadline_ = due_ = activity_deadline_ = 0;
    misses_ = 0;
    // Keep the evidence that earned promotion while the DTU resumes polling.
    // Demotion requires fresh evidence even if the old probe was successful.
    if (role == ClientRole::MASTER)
      activity_deadline_ = now + int64_t(kMasterDtuProbeTimeoutMs) * 1000;
    else state_.store(State::ABSENT);
    role_.store(role);
  }

  std::atomic<ClientRole> role_{ClientRole::UNKNOWN};
  int64_t present_us_{60000000}, absent_us_{5000000}, activity_deadline_{0};
  int64_t due_{0}, last_sent_{0}, deadline_{0};
  DtuProbeReply decoder_;
  uint8_t misses_{0};
  bool invalid_{false}, good_{false};
  std::atomic<State> state_{State::ABSENT};
  std::atomic<uint32_t> sent_{0}, valid_{0}, requests_{0}, address_{0};
  std::atomic<const char *> result_{"Not tested"};
};

}  // namespace dtu

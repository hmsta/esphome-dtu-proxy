#pragma once

#include <cstdint>

namespace dtu {

// Both nodes apply these deadlines independently. Only real local requests
// confirm a master, even if a 0x87 reply qualified the slave for election.
constexpr uint32_t kMasterDtuProbeTimeoutMs = 60000;
constexpr uint32_t kMasterDtuActivityTimeoutMs = 15000;
constexpr uint32_t kProxyWatchdogTimeoutMs = 10000;

}  // namespace dtu

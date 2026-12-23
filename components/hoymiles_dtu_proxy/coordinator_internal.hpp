#pragma once

#include "client_coordinator.hpp"
#include "event_log.hpp"
#include <algorithm>
#include <cstdio>
#include <cstring>
#include "esp_log.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "lwip/sockets.h"

namespace coordinator_detail {
constexpr const char* TAG = "coordinator";

inline SemaphoreHandle_t sem(void* mutex) {
  return static_cast<SemaphoreHandle_t>(mutex);
}

inline uint32_t clamp_u32(uint32_t value, uint32_t min_value, uint32_t max_value) {
  if (value < min_value) return min_value;
  if (value > max_value) return max_value;
  return value;
}

}  // namespace coordinator_detail

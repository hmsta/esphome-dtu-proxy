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

}  // namespace coordinator_detail

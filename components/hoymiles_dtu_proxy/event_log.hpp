#pragma once

#include <cstdarg>
#include "esphome/core/log.h"

// Keep the reference worker call sites, without the HTTP event ring or trace server.
struct DtuLog {
  void add(const char *level, const char *tag, const char *message) const {
    addf(level, tag, "%s", message);
  }

  void addf(const char *level, const char *tag, const char *format, ...) const {
    int severity = level[0] == 'e' ? ESPHOME_LOG_LEVEL_ERROR
                   : level[0] == 'w' ? ESPHOME_LOG_LEVEL_WARN : ESPHOME_LOG_LEVEL_INFO;
    va_list args;
    va_start(args, format);
    esphome::esp_log_vprintf_(severity, tag, 0, format, args);
    va_end(args);
  }
};
constexpr DtuLog g_events{};

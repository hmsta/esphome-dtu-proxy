#pragma once
// Desktop stand-ins for IDF services. These headers are outside the ESPHome component.
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

// Never expose the test server on the LAN.
#undef INADDR_ANY
#define INADDR_ANY INADDR_LOOPBACK

using esp_err_t = int;
constexpr int ESP_OK = 0, ESP_ERR_NO_MEM = 1, MALLOC_CAP_8BIT = 4;
#define ESP_ERROR_CHECK(rc) do { if ((rc) != ESP_OK) std::abort(); } while (0)
#define ESP_LOGI(tag, ...) ((void) 0)
#define ESP_LOGW(tag, ...) ((void) 0)
#define ESP_LOGE(tag, ...) ((void) 0)
constexpr int ESPHOME_LOG_LEVEL_ERROR = 1, ESPHOME_LOG_LEVEL_WARN = 2, ESPHOME_LOG_LEVEL_INFO = 3;
namespace esphome {
inline void esp_log_vprintf_(int, const char *, int, const char *fmt, va_list args) {
  std::vfprintf(stderr, fmt, args);
  std::fputc('\n', stderr);
}
}
inline unsigned esp_get_free_heap_size() { return 100000; }
inline unsigned heap_caps_get_largest_free_block(int) { return 44000; }
inline unsigned esp_random() { return 0xabcdef21; }
inline int64_t esp_timer_get_time() {
  using namespace std::chrono;
  static const auto start = steady_clock::now();
  return duration_cast<microseconds>(steady_clock::now() - start).count() + 1000;
}
inline void esp_rom_delay_us(unsigned us) { std::this_thread::sleep_for(std::chrono::microseconds(us)); }

constexpr int pdTRUE = 1, pdPASS = 1, portMAX_DELAY = -1;
inline unsigned pdMS_TO_TICKS(unsigned ms) { return ms; }
inline void vTaskDelay(unsigned ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }
inline void vTaskDelete(void *) {}
inline int uxTaskGetStackHighWaterMark(void *) { return 1000; }
inline int xTaskCreate(void (*fn)(void *), const char *, int, void *arg, int, void *) {
  std::thread(fn, arg).detach();
  return pdPASS;
}
struct Semaphore {
  Semaphore(unsigned max, unsigned count) : max(max), count(count) {}
  unsigned max, count;
  std::mutex mutex;
  std::condition_variable ready;
};
using SemaphoreHandle_t = Semaphore *;
inline Semaphore *xSemaphoreCreateMutex() { return new Semaphore(1, 1); }
inline Semaphore *xSemaphoreCreateCounting(unsigned max, unsigned count) { return new Semaphore(max, count); }
inline int xSemaphoreTake(Semaphore *s, int wait) {
  std::unique_lock<std::mutex> lock(s->mutex);
  const auto available = [s]{ return s->count != 0; };
  if (wait == portMAX_DELAY) s->ready.wait(lock, available);
  else if (!s->ready.wait_for(lock, std::chrono::milliseconds(wait), available)) return 0;
  --s->count;
  return pdTRUE;
}
inline int xSemaphoreGive(Semaphore *s) {
  std::lock_guard<std::mutex> lock(s->mutex);
  if (s->count == s->max) return 0;
  ++s->count;
  s->ready.notify_one();
  return pdTRUE;
}

using uart_port_t = int;
constexpr int UART_DATA_8_BITS = 8, UART_PARITY_DISABLE = 0, UART_STOP_BITS_1 = 1;
constexpr int UART_HW_FLOWCTRL_DISABLE = 0, UART_SCLK_DEFAULT = 0, UART_PIN_NO_CHANGE = -1;
struct uart_config_t { int baud_rate, data_bits, parity, stop_bits, flow_ctrl, source_clk; };
inline int uart_driver_install(int port, int, int, int, void *, int) { return port != 1; }
inline int uart_param_config(int, const uart_config_t *c) {
  return c->baud_rate != 9600 || c->data_bits != 8 || c->parity != 0 || c->stop_bits != 1;
}
inline int uart_set_pin(int, int tx, int rx, int, int) { return tx != 6 || rx != 7; }
inline int uart_wait_tx_done(int, unsigned) { return ESP_OK; }
inline std::vector<uint8_t> &rx_buffer() {
  static std::vector<uint8_t> data;
  return data;
}
inline void uart_flush_input(int) { rx_buffer().clear(); }
// The Python peer checks each outgoing request and sends raw data with local echo.
inline int uart_write_bytes(int, const uint8_t *bytes, size_t size) {
  assert(size == 8);
  for (size_t i = 0; i < size; ++i) std::printf("%02x", bytes[i]);
  std::printf("\n");
  std::fflush(stdout);
  char line[1024];
  if (!std::fgets(line, sizeof(line), stdin)) std::_Exit(0);
  for (const char *p = line; p[0] && p[1] && *p != '\r' && *p != '\n'; p += 2) {
    unsigned byte;
    if (std::sscanf(p, "%2x", &byte) != 1) std::abort();
    rx_buffer().push_back(static_cast<uint8_t>(byte));
  }
  return size;
}
inline int uart_read_bytes(int, uint8_t *dest, size_t size, unsigned wait_ms) {
  auto &buf = rx_buffer();
  const auto n = std::min<size_t>(3, std::min(buf.size(), size));
  if (!n) { vTaskDelay(wait_ms); return 0; }
  std::copy_n(buf.begin(), n, dest);
  buf.erase(buf.begin(), buf.begin() + n);
  return n;
}

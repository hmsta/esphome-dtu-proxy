#pragma once

#include <cerrno>
#include <cstdint>

namespace dtu {

constexpr uint32_t kControlSocketSendRetryBudgetMs = 3000;
constexpr uint32_t kControlSocketSendRetryDelayMs = 10;
constexpr uint32_t kControlSocketReceiveRetryDelayMs = 10;

inline bool socket_send_retry_allowed(int error, uint32_t elapsed_ms,
                                      uint32_t budget_ms =
                                          kControlSocketSendRetryBudgetMs) {
  const bool transient =
      error == EINTR || error == EAGAIN || error == EWOULDBLOCK;
  return transient && elapsed_ms < budget_ms;
}

inline bool socket_receive_retry_allowed(int error) {
  // lwIP documents ERR_MEM, ERR_BUF, and ERR_RTE as non-fatal. Its socket API
  // maps them to ENOMEM, ENOBUFS, and EHOSTUNREACH respectively.
  return error == EINTR || error == EAGAIN || error == EWOULDBLOCK ||
         error == ENOMEM || error == ENOBUFS || error == EHOSTUNREACH;
}

}  // namespace dtu

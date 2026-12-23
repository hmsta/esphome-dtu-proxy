#pragma once

#include <cstdint>

namespace app_config {
constexpr uint32_t kReconnectDelayMs = 1000;
constexpr uint32_t kReconnectJitterMs = 750;
constexpr uint32_t kReconnectMaximumMs = 15000;
constexpr uint32_t kProxyConnectTimeoutMs = 1500;
constexpr uint32_t kStatusIntervalMs = 2000;
constexpr uint32_t kSlaveFeedIntervalMs = 1000;
constexpr uint32_t kLocalRequestPollMs = 20;

constexpr int kLocalUartPort = 1;
constexpr int kLocalBaud = 9600;
constexpr uint8_t kLocalUartBitsPerCharacter = 10;
constexpr uint32_t kLocalTxCompletionMarginMs = 50;
constexpr uint32_t kLocalTxEchoDrainMs = 30;
constexpr uint32_t kLocalFrameAssemblyTimeoutMs = 40;
constexpr uint32_t kLocalRtuSilentIntervalUs =
    (38500000u + uint32_t(kLocalBaud) - 1u) / uint32_t(kLocalBaud);

constexpr uint8_t kLocalRequestReportQueueDepth = 16;

constexpr bool kOwnerNudgeEnabled = true;
constexpr uint8_t kOwnerNudgeByte = 0x5a;
constexpr uint8_t kOwnerNudgeStartupCount = 3;
constexpr uint32_t kOwnerNudgeGuardMs = 150;
constexpr uint32_t kOwnerNudgeHeartbeatMs = 2000;

}  // namespace app_config

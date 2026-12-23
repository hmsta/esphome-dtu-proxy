#pragma once

#include <cstddef>
#include <cstdint>

#include "../hoymiles_dtu_common/dtu_proxy_policy.hpp"
#include "../hoymiles_dtu_common/dtu_timing.hpp"

namespace app_config {
constexpr uint16_t kClientTcpPort = 8812;
constexpr int kMeterUartPort = 1;
constexpr int kMeterBaud = 9600;
constexpr uint32_t kMeterTxEchoDrainMs = 30;

constexpr uint16_t kKnownMeterStartRegister = 0x2006;
constexpr uint16_t kKnownMeterRegisterCount = 0x002c;

constexpr uint32_t kCacheValiditySeconds = 300;
constexpr uint32_t kMeterPollIntervalMs = 500;
constexpr uint32_t kMeterResponseTimeoutMs = 350;
constexpr uint32_t kMeterFailureLogIntervalSeconds = 10;
constexpr uint32_t kNetworkTransitionGraceMs = 5000;
constexpr uint8_t kMaxLearnedMasterRequests = 8;

constexpr char kDefaultPriority[][dtu::kProxyGatewayIdLength] = {
    "GW-01", "GW-02", "GW-03", "GW-04", "GW-05",
};
constexpr size_t kMaxClients = sizeof(kDefaultPriority) / sizeof(kDefaultPriority[0]);
constexpr uint8_t kMaxConnectionTasks = kMaxClients + 1;
constexpr int kClientTcpListenBacklog = 2;
constexpr size_t kResyncQueueDepth = 8;
constexpr uint32_t kConnectionTaskStackBytes = 3328;
constexpr uint32_t kResyncWorkerTaskStackBytes = 8192;
constexpr uint32_t kClientResyncBudgetMs = 20000;
constexpr uint32_t kResourceRecoverySettleMs = 2000;
constexpr uint32_t kClientAdmissionStaggerMs = 500;
constexpr uint32_t kResourceAdmissionMinFreeHeapBytes = 40 * 1024;
constexpr uint32_t kResourceAdmissionMinLargestBlockBytes = 12 * 1024;
constexpr uint32_t kResourceAdmissionLogIntervalMs = 10000;
constexpr uint32_t kClientScanRequestTimeoutMs = 30000;
constexpr uint32_t kClientScanLeaseMs = 10000;
constexpr uint32_t kCachePublishIntervalMs = 2000;
constexpr uint32_t kCacheTransactionPhaseTimeoutMs = 5000;
constexpr uint8_t kCacheTransactionAttempts = 3;
constexpr uint32_t kClientTransactionQuarantineBaseMs = 30000;
constexpr uint32_t kClientTransactionQuarantineMaximumMs = 240000;
constexpr uint32_t kCommitRecoveryHoldMs = 15000;
constexpr uint32_t kNetworkRecoveryElectionSettleMs = 5000;
constexpr uint32_t kClientLivenessTimeoutMs = 10000;
constexpr uint32_t kMasterLeaseSafetyMarginMs = 5000;

}  // namespace app_config

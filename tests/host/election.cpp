#include <cassert>
#include <cstring>
#include "../../components/hoymiles_dtu_common/dtu_proxy_policy.hpp"

using namespace dtu;

struct Peer {
  char gateway_id[kProxyGatewayIdLength]{};
  ClientRole role = ClientRole::SLAVE;
  bool connected = true, healthy = true, cache_synchronized = true;
  bool resyncing = false, quarantined = false;
  uint64_t committed_generation = 0;
  bool wifi_report_valid = true;
  int8_t wifi_connected_rssi = -60;
  uint64_t slave_present_until_ms = 0;
  bool master_dtu_confirmed = false;
  uint64_t master_probe_started_ms = 0, last_local_request_ms = 0;
};

int main() {
  GatewayStatus status{};
  for (bool present : {false, true}) {
    const auto frame = make_status_payload(-60, present);
    assert(frame == std::vector<uint8_t>({3, 196, 0, 0, 0, 39, 16, uint8_t(present)}));
    assert(parse_status_payload(frame, status));
    assert(status.rssi == -60 && status.slave_present == present);
    for (size_t n = 0; n < frame.size(); ++n)
      assert(!parse_status_payload({frame.begin(), frame.begin() + n}, status));
    auto invalid = frame;
    invalid.push_back(0);
    assert(!parse_status_payload(invalid, status));
    for (size_t i : {0, 2, 3, 4, 5, 6, 7}) {
      invalid = frame;
      invalid[i] ^= 2;
      assert(!parse_status_payload(invalid, status));
    }
  }
  assert(!parse_status_payload({2, 196, 0, 0, 0, 39, 16}, status));

  const char priority[][kProxyGatewayIdLength] = {"GW-01", "GW-02", "GW-03"};
  Peer peers[3];
  for (int i = 0; i < 3; ++i) proxy_copy_gateway_id(peers[i].gateway_id, priority[i]);
  auto& first = peers[0];
  auto& second = peers[1];
  auto& third = peers[2];
  first.wifi_connected_rssi = -30;
  ProxyCommitRecovery recovery{};
  auto elect = [&](uint64_t now) {
    return proxy_elect_master_with_recovery(peers, priority, recovery, now, nullptr, 60000);
  };
  assert(!elect(1));
  assert(!elect(600000));  // No timed fallback ever.
  assert(proxy_choose_master_index(peers, priority, 600000) == -1);
  proxy_note_slave_presence(second, true, 600000, 10000);
  proxy_note_slave_presence(third, true, 600000, 10000);
  assert(proxy_choose_master_index(peers, priority, 600001) == 1);
  second.quarantined = true;
  assert(proxy_choose_master_index(peers, priority, 600001) == 2);
  second.quarantined = false;
  third.wifi_connected_rssi = -50;
  assert(proxy_choose_master_index(peers, priority, 600001) == 2);
  proxy_note_slave_presence(third, false, 600002, 10000);
  assert(elect(600003) && second.role == ClientRole::MASTER);
  assert(!second.master_dtu_confirmed);
  proxy_note_slave_presence(second, false, 600004, 10000);  // late slave STATUS
  assert(!elect(620000) && second.role == ClientRole::MASTER);
  assert(proxy_check_master_dtu(second, 660003, 60000, 15000) == ProxyMasterDtuCheck::NONE);
  assert(proxy_check_master_dtu(second, 660004, 60000, 15000) == ProxyMasterDtuCheck::MISSING);
  assert(elect(660004) && second.role == ClientRole::SLAVE);
  assert(!elect(760000));

  // Passive discovery elects, only a subsequent master request confirms.
  assert(proxy_note_local_request(third, 760000, 10000));
  assert(elect(760001) && third.role == ClientRole::MASTER && !third.master_dtu_confirmed);
  assert(!proxy_note_local_request(third, 760002, 10000) && third.master_dtu_confirmed);
  proxy_note_slave_presence(first, true, 770000, 10000);
  assert(!elect(770001) && third.role == ClientRole::MASTER);
  assert(proxy_check_master_dtu(third, 775002, 60000, 15000) == ProxyMasterDtuCheck::NONE);
  assert(proxy_check_master_dtu(third, 775003, 60000, 15000) == ProxyMasterDtuCheck::MISSING);
  assert(elect(775003) && first.role == ClientRole::MASTER);

  // Loss of eligibility clears the old master proof. Expiry and recovery
  // preferences cannot elect a silent or disconnected candidate.
  first.healthy = false;
  assert(elect(775004) && !first.slave_present_until_ms);
  first.healthy = true;
  proxy_begin_master_recovery_until(recovery, "GW-01", 800000);
  proxy_note_slave_presence(second, true, 776000, 10000);
  assert(!elect(776001) && recovery.active);
  assert(!elect(800001) && !recovery.active);
  assert(proxy_choose_master_index(peers, priority, 800001) == -1);
  proxy_begin_master_recovery_until(recovery, "GW-01", 820000);
  proxy_note_slave_presence(first, true, 800002, 10000);
  first.connected = false;
  assert(!elect(800003));
  first.connected = true;
  assert(elect(800004) && first.role == ClientRole::MASTER);
  assert(recovery.restored_probe_guard_active && !first.master_dtu_confirmed);
  assert(proxy_check_master_dtu(first, 860005, 60000, 15000) == ProxyMasterDtuCheck::MISSING);
  assert(elect(860005) && first.role == ClientRole::SLAVE);
  assert(!recovery.restored_probe_guard_active);
}

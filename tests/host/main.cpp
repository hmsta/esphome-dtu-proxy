#include "meter_poller.hpp"
#include "dtu_meter_data.hpp"
#include <csignal>
#include "fleet_test.hpp"

int main() {
  test_fleet();
  std::signal(SIGPIPE, SIG_IGN);
  alarm(90);
  static ClientCoordinator coordinator(30);
  static MeterPoller poller(coordinator);
  coordinator.init();
  if (!poller.init(6, 7) || !coordinator.start_tcp_server()) return 2;
  coordinator.complete_network_transition();
  std::thread([]{ poller.run(); }).detach();
  while (true) {
    ClientCoordinator::Snapshot s;
    if (!coordinator.try_snapshot(s)) {
      vTaskDelay(10);
      continue;
    }
    const auto fleet = s.assess(EXPECTED, 5);
    if (s.connected < 5) {
      assert(!fleet.healthy && fleet.missing == 5 - s.connected && !fleet.unexpected);
      if (s.connected == 4 && s.master[0])
        std::fprintf(stderr, "fleet incomplete: master=%s\n", s.master);
    }
    if (fleet.healthy && s.confirmed && s.synced == 5) {
      for (size_t i = 0; i < 5; ++i) {
        const auto *g = fleet.members[i];
        assert(g && std::strcmp(g->id, EXPECTED[i]) == 0);
        assert(g->connected && g->healthy && g->synchronized && !g->resyncing);
        assert(g->ack_age_ms(s.sampled_ms) >= 0);
      }
      const auto data = dtu::summarize_meter_data(s.meter, s.meter_count, s.sampled_ms);
      if (data.power_available && data.energy_available && data.energy.total_imported_wh == 15000)
        std::fprintf(stderr, "snapshot ok: master=%s power=%ld generation=%llu\n", s.master,
                     static_cast<long>(data.power.phase_total_power),
                     static_cast<unsigned long long>(s.generation));
    }
    vTaskDelay(100);
  }
}

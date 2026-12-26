#pragma once

#include <cassert>
#include "fleet.hpp"

constexpr const char *EXPECTED[] = {"GW-01", "GW-02", "GW-03", "GW-04", "GW-05"};

inline void test_fleet() {
  dtu::GatewayCounterOrigin origin;
  dtu::GatewaySnapshot raw, counters;
  origin.observe("GW-01", raw);
  raw.prepare_timeouts = 8;
  raw.commit_timeouts = 3;
  raw.master_attempts = 17;
  origin.observe("GW-01", raw);
  origin.copy(raw, counters);
  assert(counters.prepare_timeouts == 8 && counters.commit_timeouts == 3 && counters.master_attempts == 17);
  origin.observe("GW-02", raw);
  origin.copy(raw, counters);
  assert(!counters.prepare_timeouts && !counters.commit_timeouts && !counters.master_attempts);
  ++raw.prepare_timeouts;
  ++raw.commit_timeouts;
  ++raw.master_attempts;
  origin.observe("GW-02", raw);
  origin.copy(raw, counters);
  assert(counters.prepare_timeouts == 1 && counters.commit_timeouts == 1 && counters.master_attempts == 1);

  dtu::FleetSnapshot s;
  auto health = s.assess(EXPECTED, 5);
  assert(!health.healthy && health.missing == 5 && !health.unexpected);
  dtu::proxy_copy_gateway_id(s.master, "GW-01");

  // Even one healthy master cannot stand in for four never-seen members.
  for (unsigned i = 0; i < 5; ++i) {
    auto &g = s.gateways[4 - i];
    dtu::proxy_copy_gateway_id(g.id, EXPECTED[i]);
    g.connected = g.healthy = g.synchronized = true;
    g.prepare_timeouts = i;
    g.commit_timeouts = i + 10;
    g.master_attempts = i + 20;
    s.connected = s.healthy_count = s.synced = i + 1;
    health = s.assess(EXPECTED, 5);
    assert(health.healthy == (i == 4) && health.missing == 4 - i && !health.unexpected);
    assert(s.assess(nullptr, 0).healthy);  // discovery-only lab
    assert(health.members[i] == &g);
    assert(health.members[i]->prepare_timeouts == i && health.members[i]->commit_timeouts == i + 10);
    assert(health.members[i]->master_attempts == i + 20);
  }
  assert(!s.confirmed && health.healthy);  // DTU traffic is a separate observation
  auto &fifth = s.gateways[0];
  assert(fifth.ack_age_ms(2000) == -1);
  fifth.last_ack_ms = 100;
  assert(fifth.ack_age_ms(2000) == 1900 && fifth.ack_age_ms(50) == -1);
  fifth.synchronized = false;
  --s.synced;
  assert(!s.assess(EXPECTED, 5).healthy && fifth.ack_age_ms(2000) == -1);
  fifth.synchronized = true;
  ++s.synced;
  --s.healthy_count;
  assert(!s.assess(EXPECTED, 5).healthy);
  ++s.healthy_count;
  s.master[0] = 0;
  assert(!s.assess(EXPECTED, 5).healthy);
  dtu::proxy_copy_gateway_id(s.master, "GW-01");

  // Same number of connections, wrong identity or a duplicate.
  for (auto id : {"gw-05", "LAB-C3", "GW-01"}) {
    dtu::proxy_copy_gateway_id(fifth.id, id);
    health = s.assess(EXPECTED, 5);
    assert(!health.healthy && health.missing == 1 && health.unexpected == 1);
    assert(!health.members[4]);
  }
  dtu::proxy_copy_gateway_id(fifth.id, "LAB-C3");
  health = s.assess(EXPECTED, 4);
  assert(!health.healthy && health.unexpected == 1 && !health.missing);
  fifth.connected = false;
  --s.connected;
  --s.healthy_count;
  --s.synced;
  assert(fifth.ack_age_ms(2000) == -1);
  assert(s.assess(EXPECTED, 4).healthy);  // ignore old, unrelated slots
  assert(!s.assess(nullptr, 0).healthy);
  assert(!s.assess(EXPECTED, 5).healthy);
}

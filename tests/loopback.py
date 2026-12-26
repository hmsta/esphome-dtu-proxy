"""Host test of the production coordinator and RS485 driver, with POSIX sockets and a fake UART."""
import contextlib

import io
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
from threading import Thread
import time
ROOT = Path(__file__).resolve().parents[1]
COMMON = ROOT / "components/hoymiles_dtu_common"
PORT = ROOT / "components/hoymiles_dtu_proxy"


BUILD = ROOT / ".lab" / "loopback"
HOST = ROOT / "tests" / "host"
WSL = ["wsl", "--exec"] if os.name == "nt" else []

def build():
    BUILD.mkdir(parents=True, exist_ok=True)
    for name in ("esp_heap_caps.h esp_log.h esp_random.h esp_system.h esp_timer.h esp_rom_sys.h "
                 "esphome/core/log.h freertos/FreeRTOS.h freertos/semphr.h freertos/task.h "
                 "lwip/sockets.h lwip/tcp.h driver/gpio.h driver/uart.h").split():
        stub = BUILD / name
        stub.parent.mkdir(exist_ok=True, parents=True)
        stub.write_text('#include "platform.h"\n')
    subprocess.run(WSL + ["g++", "-std=c++14", "-Wall", "-Wextra", "-Werror",
                          "tests/host/election.cpp", "components/hoymiles_dtu_common/dtu_protocol.cpp",
                          "-o", ".lab/loopback/election"], cwd=ROOT, check=True, timeout=60)
    subprocess.run(WSL + [".lab/loopback/election"], cwd=ROOT, check=True, timeout=10)
    print("PASS fixed status, election and recovery", flush=True)
    sources = sorted(PORT.glob("*.cpp")) + sorted(COMMON.glob("*.cpp"))
    sources.remove(PORT / "hoymiles_dtu_proxy.cpp")
    inputs = [str(f.relative_to(ROOT).as_posix()) for f in sources]
    subprocess.run(WSL + ["g++", "-std=c++14", "-pthread", "-Itests/host", "-I.lab/loopback",
                          "-Icomponents/hoymiles_dtu_proxy", "-Icomponents/hoymiles_dtu_common",
                          "-include", "platform.h",
                          "tests/host/main.cpp", *inputs, "-o", ".lab/loopback/proxy"],
                   cwd=ROOT, check=True, timeout=120)

def exercise():
    import client_emulator as dtup
    import meter_emulator as meter

    power = dtup.KNOWN_METER_REQUEST
    energy = meter.append_crc(bytes.fromhex("1e 03 10 1e 00 12"))
    static = {meter.append_crc(bytes([30, 3, 0, reg, 0, 1])) for reg in (0, 1, 3, 6)}
    expected = static | {power, energy}
    sent = set()
    errors = []
    peers = []
    present = set()

    status_v3 = bytes.fromhex("03 c4 00 00 00 27 10")
    committed = {}

    learned = False
    rejected_crc = False
    returning = None
    resynced_dynamic = set()

    def run_meter():
        nonlocal rejected_crc
        try:
            for line in process.stdout:
                raw = bytes.fromhex(line)
                req = meter.parse_request(raw)
                assert req and raw in expected, raw.hex()
                if raw == energy:
                    response = meter.float32_response(req, [6., 1., 2., 3., 0., 15., 4., 5., 6.])
                else:
                    response = meter.make_response(req, len(sent) + 1)
                if raw == power and not rejected_crc:
                    # A poisoned sample must never appear in any PREPARE.
                    response = response[:-1] + bytes([response[-1] ^ 0xFF])
                    rejected_crc = True
                else:
                    sent.add((raw, response))
                process.stdin.write((raw + response).hex() + "\n")
                process.stdin.flush()
        except Exception as exc:
            errors.append(exc)

    def pump(duration):
        nonlocal learned
        end = time.monotonic() + duration
        while time.monotonic() < end:
            if errors:
                raise errors[0]
            assert process.poll() is None, "host proxy exited"
            ready = select.select([p.sock for p in peers], [], [], 0.03)[0] if peers else []
            if not peers:
                time.sleep(0.02)
            for peer in peers:
                if peer.sock in ready:
                    data = peer.sock.recv(4096)
                    assert data, f"{peer.gateway} unexpectedly disconnected"
                    peer.rx.extend(data)
                    while (msg := dtup.try_decode(peer.rx)) is not None:
                        if msg.msg_type == dtup.HELLO_ACK:
                            assert msg.payload == bytes([3]), "missing presence capability"
                        if msg.msg_type == dtup.PREPARE_CACHE:
                            req, resp, fixed, validity = dtup.parse_cache_payload(msg.payload)
                            assert (req, resp) in sent, "cache differs from raw UART frames"
                            assert fixed == (req in static)
                            if fixed:
                                assert validity == 0
                            elif peer is returning and req not in peer.cache:
                                # Resync transfers remaining lifetime, never a new 300 s lease.
                                assert 0 < validity < 300000, (req.hex(), validity)
                                resynced_dynamic.add(req)
                            else:
                                assert validity == 300000
                        if msg.msg_type == dtup.COMMIT_CACHE:
                            committed.setdefault((msg.sequence, msg.generation), []).append(peer.gateway)
                        assert msg.msg_type not in (0x65, 0x67), "unexpected scan response"

                        peer.handle(msg)
                if peer.session_id and time.monotonic() >= peer.next_status:
                    payload = status_v3 + bytes([peer.role == 2 and peer.gateway in present])

                    peer.send(dtup.STATUS, generation=peer.last_commit_generation, payload=payload)
                    peer.next_status = time.monotonic() + 2
                    if peer.gateway in present:
                        peer.maybe_report_master_request()
                    if peer.role == 1 and not learned:
                        peer.send(dtup.LOCAL_REQUEST_REPORT, payload=energy)
                        learned = True
            assert sum(p.role == 1 for p in peers) <= 1, "two simultaneous masters"

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 8812))
    log = BUILD / "host.log"
    with log.open("w") as events, contextlib.redirect_stdout(io.StringIO()):
        process = subprocess.Popen(WSL + [".lab/loopback/proxy"], cwd=ROOT, stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=events, text=True)
        thread = Thread(target=run_meter, daemon=True)
        thread.start()
        try:
            for _ in range(100):
                if "client TCP listening on 8812" in log.read_text():
                    break
                pump(0.1)
            else:
                raise RuntimeError("host listener not ready")
            pump(2.1)
            for n in range(1, 6):
                peer = dtup.ClientEmulator("127.0.0.1", 8812, f"GW-0{n}", True)
                peer.next_status = 0
                peer.connect()
                peers.append(peer)
            # Outlast the proxy's existing 15 s boot lease, not just connection setup.
            pump(15)
            assert all(p.role == 2 for p in peers), "cold start elected without a DTU"
            # Bad flag, truncated v3 and a valid but out-of-session report cannot elect.
            peers[1].send(dtup.STATUS, payload=status_v3 + bytes([2]))
            peers[2].send(dtup.STATUS, payload=status_v3)
            saved = peers[3].session_id
            peers[3].session_id ^= 1
            peers[3].send(dtup.STATUS, payload=status_v3 + bytes([1]))
            peers[3].session_id = saved
            pump(1.2)
            assert all(p.role == 2 for p in peers), "invalid status elected a master"
            present.add("GW-04")
            peers[3].next_status = 0
            pump(2.5)
            assert [p.gateway for p in peers if p.role == 1] == ["GW-04"]
            committed.clear()
            present.add("GW-05")
            deadline = time.monotonic() + 34
            while time.monotonic() < deadline:
                pump(0.2)
                if all(set(p.cache) == expected for p in peers):
                    break
            assert all(set(p.cache) == expected for p in peers), "missing committed meter blocks"
            master, = [p.gateway for p in peers if p.role == 1]
            assert len({p.session_id for p in peers}) == 1 and peers[0].session_id
            assert rejected_crc
            peers[-1].send(0x64, sequence=123)
            pump(4)

            complete = [order for order in committed.values() if len(set(order)) == 5]
            assert len(complete) >= 2 and all(order[0] == master for order in complete)
            assert "snapshot ok: master=" + master in log.read_text()

            # Drop the active socket immediately after a full fleet commit.
            # Its 10 s watchdog plus 5 s safety interval must precede failover.
            n = len(complete)
            deadline = time.monotonic() + 5
            while sum(len(set(order)) == 5 for order in committed.values()) == n:
                assert time.monotonic() < deadline, "no new fleet commit"
                pump(0.05)
            old = next(p for p in peers if p.gateway == master)
            final_generation = old.last_commit_generation
            peers.remove(old)
            old.sock.close()
            dropped = time.monotonic()
            pump(14)
            assert not any(p.role == 1 for p in peers), "early replacement master"
            while not any(p.role == 1 for p in peers):
                assert time.monotonic() - dropped < 21, "failover stalled"
                pump(0.1)
            elapsed = time.monotonic() - dropped
            assert elapsed >= 14.7, f"recovery guard ended early at {elapsed}s"
            replacement, = [p.gateway for p in peers if p.role == 1]
            assert replacement == "GW-05", "an absent gateway was elected"
            pump(2.5)
            assert all(p.last_commit_generation > final_generation for p in peers)
            assert "fleet incomplete: master=" + replacement in log.read_text()
            returning = dtup.ClientEmulator("127.0.0.1", 8812, master, True)
            returning.next_status = 0
            returning.connect()
            peers.append(returning)
            pump(5)
            assert set(returning.cache) == expected and returning.role == 2
            assert resynced_dynamic == {power, energy}
            assert [p.gateway for p in peers if p.role == 1] == [replacement]
            assert "snapshot ok: master=" + replacement in log.read_text()

            # Withdraw all slave evidence, keep every socket and STATUS
            # alive and stop only the confirmed master's local DTU requests.
            present.clear()
            pump(12)
            assert [p.gateway for p in peers if p.role == 1] == [replacement]
            pump(6)
            assert all(p.role == 2 for p in peers), "STATUS kept silent master alive"
            # Passive discovery requires a valid request, even without a positive STATUS.
            silent = peers[0]
            assert silent.gateway == "GW-01"
            silent.send(dtup.LOCAL_REQUEST_REPORT, payload=power[:-1] + bytes([power[-1] ^ 1]))
            pump(0.8)
            assert all(p.role == 2 for p in peers), "bad request elected a master"
            silent.send(dtup.LOCAL_REQUEST_REPORT, payload=power)
            pump(1)
            assert [p.gateway for p in peers if p.role == 1] == ["GW-01"]
            silent.send(dtup.LOCAL_REQUEST_REPORT, payload=power)
            pump(0.5)
            assert "snapshot ok: master=GW-01" in log.read_text()
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            for peer in peers:
                peer.sock.close()
            thread.join(timeout=2)
    print(f"PASS localhost:8812, simultaneous startup, absent, invalid STATUS excluded, 5 client emulators, {master} first on {len(complete)} "
          "fleet commits, 4 static + power + learned energy, echoed fragmented UART, "
          f"bad CRC rejection, obsolete scan ignored, snapshot, failover to {replacement} "
          f"after {elapsed:.1f}s, former master resynced as slave, "
          "silent master removed, passive discovery recovered")

if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Tests require Python assertions")
    build()
    exercise()

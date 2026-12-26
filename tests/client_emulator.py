"""In-memory gateway model for testing DTUP transactions."""
from __future__ import annotations

import binascii
import socket
import struct
import time
from dataclasses import dataclass

MAGIC = 0x44545550  # DTUP
VERSION = 1
HEADER_LEN = 40
MAX_PAYLOAD = 4096

HELLO = 0x01
HELLO_ACK = 0x02
ROLE_SET = 0x20
PREPARE_CACHE = 0x30
READY = 0x31
PREPARE_REJECT = 0x32
COMMIT_CACHE = 0x40
COMMIT_ACK = 0x41
COMMIT_REJECT = 0x42
ABORT = 0x50
LOCAL_REQUEST_REPORT = 0x60
STATUS = 0x61
EVENT = 0x62
ERROR = 0x7E

ROLE_NAMES = {0: "UNKNOWN", 1: "MASTER", 2: "SLAVE"}
TYPE_NAMES = {
    HELLO: "HELLO",
    HELLO_ACK: "HELLO_ACK",
    ROLE_SET: "ROLE_SET",
    PREPARE_CACHE: "PREPARE_CACHE",
    READY: "READY",
    PREPARE_REJECT: "PREPARE_REJECT",
    COMMIT_CACHE: "COMMIT_CACHE",
    COMMIT_ACK: "COMMIT_ACK",
    COMMIT_REJECT: "COMMIT_REJECT",
    ABORT: "ABORT",
    LOCAL_REQUEST_REPORT: "LOCAL_REQUEST_REPORT",
    STATUS: "STATUS",
    EVENT: "EVENT",
    ERROR: "ERROR",
}

KNOWN_METER_REQUEST = bytes.fromhex("1e 03 20 06 00 2c ad b9")


@dataclass
class Message:
    msg_type: int
    session_id: int
    sequence: int
    generation: int
    payload: bytes


@dataclass
class PreparedCache:
    sequence: int
    generation: int
    request: bytes
    response: bytes
    is_static: bool
    validity_ms: int


def crc32_ieee(data: bytes) -> int:
    return binascii.crc32(data) & 0xFFFFFFFF


def encode_message(msg_type: int, session_id: int, sequence: int, generation: int, payload: bytes = b"") -> bytes:
    header = bytearray()
    header += struct.pack(">I", MAGIC)
    header += bytes((VERSION, msg_type & 0xFF))
    header += struct.pack(">H", HEADER_LEN)
    header += struct.pack(">I", len(payload))
    header += struct.pack(">Q", session_id & 0xFFFFFFFFFFFFFFFF)
    header += struct.pack(">Q", sequence & 0xFFFFFFFFFFFFFFFF)
    header += struct.pack(">Q", generation & 0xFFFFFFFFFFFFFFFF)
    header += b"\x00\x00\x00\x00"
    header_crc = crc32_ieee(bytes(header))
    header[-4:] = struct.pack(">I", header_crc)
    return bytes(header) + payload + struct.pack(">I", crc32_ieee(payload))


def try_decode(buffer: bytearray) -> Message | None:
    while len(buffer) >= 4 and struct.unpack(">I", buffer[:4])[0] != MAGIC:
        del buffer[0]
    if len(buffer) < HEADER_LEN:
        return None

    magic, version, msg_type, header_len, payload_len = struct.unpack(">IBBHI", buffer[:12])
    if magic != MAGIC:
        del buffer[0]
        return None
    if version != VERSION or header_len != HEADER_LEN or payload_len > MAX_PAYLOAD:
        raise ValueError(f"bad header version={version} header_len={header_len} payload_len={payload_len}")

    header = bytearray(buffer[:HEADER_LEN])
    expected_header_crc = struct.unpack(">I", header[-4:])[0]
    header[-4:] = b"\x00\x00\x00\x00"
    if crc32_ieee(bytes(header)) != expected_header_crc:
        raise ValueError("bad header CRC")

    total_len = HEADER_LEN + payload_len + 4
    if len(buffer) < total_len:
        return None

    session_id, sequence, generation = struct.unpack(">QQQ", buffer[12:36])
    payload = bytes(buffer[HEADER_LEN:HEADER_LEN + payload_len])
    expected_payload_crc = struct.unpack(">I", buffer[HEADER_LEN + payload_len:total_len])[0]
    if crc32_ieee(payload) != expected_payload_crc:
        raise ValueError("bad payload CRC")

    del buffer[:total_len]
    return Message(msg_type, session_id, sequence, generation, payload)


def parse_cache_payload(payload: bytes) -> tuple[bytes, bytes, bool, int]:
    if len(payload) < 10:
        raise ValueError("cache payload too short")
    request_len, response_len = struct.unpack(">HH", payload[:4])
    is_static = payload[4] != 0
    validity_ms = struct.unpack(">I", payload[6:10])[0]
    expected = 10 + request_len + response_len
    if len(payload) != expected:
        raise ValueError(f"cache payload length mismatch got={len(payload)} expected={expected}")
    request = payload[10:10 + request_len]
    response = payload[10 + request_len:]
    return request, response, is_static, validity_ms


def hex_bytes(data: bytes) -> str:
    return " ".join(f"{b:02X}" for b in data)


def describe_cache(request: bytes, response: bytes, is_static: bool, validity_ms: int) -> str:
    reg = None
    count = None
    if len(request) == 8:
        reg = (request[2] << 8) | request[3]
        count = (request[4] << 8) | request[5]
    if reg is not None:
        return f"reg=0x{reg:04X} count={count} static={is_static} validity_ms={validity_ms} response_len={len(response)}"
    return f"request={hex_bytes(request)} static={is_static} validity_ms={validity_ms} response_len={len(response)}"


class ClientEmulator:
    def __init__(
        self,
        host: str,
        port: int,
        gateway: str,
        report_master_request: bool,
        abortive_close: bool = False,
        ready_delay: float = 0.0,
        commit_delay: float = 0.0,
    ):
        self.host = host
        self.port = port
        self.gateway = gateway
        self.report_master_request = report_master_request
        self.abortive_close = abortive_close
        self.ready_delay = max(0.0, ready_delay)
        self.commit_delay = max(0.0, commit_delay)
        self.session_id = 0
        self.role = 0
        self.sock: socket.socket | None = None
        self.rx = bytearray()
        self.prepared: dict[tuple[int, int], PreparedCache] = {}
        self.cache: dict[bytes, PreparedCache] = {}
        self.last_committed: tuple[int, int] | None = None
        self.last_commit_generation = 0
        self.last_report_generation = -1

    def send(self, msg_type: int, sequence: int = 0, generation: int = 0, payload: bytes = b"") -> None:
        assert self.sock is not None
        frame = encode_message(msg_type, self.session_id, sequence, generation, payload)
        self.sock.sendall(frame)
        print(f"TX {TYPE_NAMES.get(msg_type, hex(msg_type))} seq={sequence} gen={generation} bytes={len(payload)}")

    def connect(self) -> None:
        self.sock = socket.create_connection((self.host, self.port), timeout=5)
        self.sock.setblocking(False)
        print(f"connected to {self.host}:{self.port} as {self.gateway}")
        payload = self.gateway.encode("ascii", "replace")[:15].ljust(16, b"\x00")
        self.send(HELLO, payload=payload)

    def handle(self, msg: Message) -> None:
        name = TYPE_NAMES.get(msg.msg_type, hex(msg.msg_type))
        print(f"RX {name} session={msg.session_id} seq={msg.sequence} gen={msg.generation} bytes={len(msg.payload)}")

        if msg.msg_type == HELLO_ACK:
            self.session_id = msg.session_id
            print(f"session set to {self.session_id}")
        elif msg.msg_type == ROLE_SET:
            if len(msg.payload) == 1:
                self.role = msg.payload[0]
                print(f"role={ROLE_NAMES.get(self.role, self.role)}")
        elif msg.msg_type == PREPARE_CACHE:
            try:
                request, response, is_static, validity_ms = parse_cache_payload(msg.payload)
                self.prepared[(msg.sequence, msg.generation)] = PreparedCache(
                    msg.sequence, msg.generation, request, response, is_static, validity_ms
                )
                print("prepared", describe_cache(request, response, is_static, validity_ms))
                if self.ready_delay:
                    time.sleep(self.ready_delay)
                self.send(READY, msg.sequence, msg.generation)
            except Exception as exc:
                print(f"prepare reject: {exc}")
                self.send(PREPARE_REJECT, msg.sequence, msg.generation)
        elif msg.msg_type == COMMIT_CACHE:
            if self.commit_delay:
                time.sleep(self.commit_delay)
            key = (msg.sequence, msg.generation)
            prepared = self.prepared.pop(key, None)
            if prepared is None:
                if self.last_committed == key:
                    print("duplicate commit acknowledged")
                    self.send(COMMIT_ACK, msg.sequence, msg.generation)
                else:
                    print("commit reject: no prepared cache")
                    self.send(COMMIT_REJECT, msg.sequence, msg.generation)
            else:
                self.cache[prepared.request] = prepared
                self.last_committed = key
                self.last_commit_generation = msg.generation
                print("committed", describe_cache(prepared.request, prepared.response, prepared.is_static, prepared.validity_ms))
                self.send(COMMIT_ACK, msg.sequence, msg.generation)
        elif msg.msg_type == ABORT:
            self.prepared.pop((msg.sequence, msg.generation), None)
            print("abort acknowledged locally")

    def maybe_report_master_request(self) -> None:
        if not self.report_master_request or self.role != 1:
            return
        newest_generation = max((item.generation for item in self.cache.values()), default=0)
        if newest_generation == self.last_report_generation:
            return
        self.last_report_generation = newest_generation
        self.send(LOCAL_REQUEST_REPORT, payload=KNOWN_METER_REQUEST)

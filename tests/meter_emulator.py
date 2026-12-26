"""Synthetic DTSU666 meter frames for the loopback test."""
import struct
from dataclasses import dataclass

READ_HOLDING_REGISTERS = 0x03
DEFAULT_SLAVE_ID = 0x1E


@dataclass
class ReadRequest:
    slave_id: int
    function: int
    start_register: int
    register_count: int


def modbus_crc(data: bytes) -> int:
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc & 0xFFFF


def append_crc(data: bytes) -> bytes:
    crc = modbus_crc(data)
    return data + bytes((crc & 0xFF, (crc >> 8) & 0xFF))


def parse_request(frame: bytes) -> ReadRequest | None:
    if len(frame) != 8:
        return None
    if modbus_crc(frame[:-2]) != frame[-2] | (frame[-1] << 8):
        return None
    slave_id, function, start_hi, start_lo, count_hi, count_lo = frame[:6]
    return ReadRequest(
        slave_id=slave_id,
        function=function,
        start_register=(start_hi << 8) | start_lo,
        register_count=(count_hi << 8) | count_lo,
    )


def exception_response(req: ReadRequest, code: int = 0x02) -> bytes:
    return append_crc(bytes((req.slave_id, req.function | 0x80, code)))


def registers_response(req: ReadRequest, registers: list[int]) -> bytes:
    payload = bytearray((req.slave_id, req.function, len(registers) * 2))
    for reg in registers:
        payload += int(reg & 0xFFFF).to_bytes(2, "big")
    return append_crc(bytes(payload))


def float32_response(req: ReadRequest, values: list[float]) -> bytes:
    payload = bytearray((req.slave_id, req.function, len(values) * 4))
    for value in values:
        payload += struct.pack(">f", float(value))
    return append_crc(bytes(payload))


def static_registers(start_register: int, count: int) -> list[int] | None:
    static_map = {
        0x0000: 0x0101,  # model/revision placeholder
        0x0001: 0x0001,  # alternate revision placeholder
        0x0003: 0x0003,  # three phase
        0x0006: 0x0064,  # CT amps/ratio placeholder: 100
    }
    regs = []
    for offset in range(count):
        value = static_map.get(start_register + offset)
        if value is None:
            return None
        regs.append(value)
    return regs


def dynamic_values(sample: int) -> list[float]:
    step = float(sample % 1000)
    voltage_step = float(sample % 20)
    phase_a_power = 2300.0 + step
    phase_b_power = 2500.0 + step
    phase_c_power = 2700.0 + step
    phase_a_reactive = 200.0 + step / 10.0
    phase_b_reactive = 220.0 + step / 10.0
    phase_c_reactive = 240.0 + step / 10.0
    phase_a_apparent = 2400.0 + step
    phase_b_apparent = 2600.0 + step
    phase_c_apparent = 2800.0 + step
    values = [
        2300.0 + voltage_step,  # L1 voltage, 0.1 V
        2310.0 + voltage_step,  # L2 voltage, 0.1 V
        2320.0 + voltage_step,  # L3 voltage, 0.1 V
        1000.0 + step,          # L1 current, mA
        1100.0 + step,          # L2 current, mA
        1200.0 + step,          # L3 current, mA
        phase_a_power + phase_b_power + phase_c_power,  # total active power
        phase_a_power,
        phase_b_power,
        phase_c_power,
        phase_a_reactive + phase_b_reactive + phase_c_reactive,
        phase_a_reactive,
        phase_b_reactive,
        phase_c_reactive,
        phase_a_apparent + phase_b_apparent + phase_c_apparent,
        phase_a_apparent,
        phase_b_apparent,
        phase_c_apparent,
        980.0,  # total power factor, scaled by 1000
        975.0,  # L1 power factor, scaled by 1000
        970.0,  # L2 power factor, scaled by 1000
        965.0,  # L3 power factor, scaled by 1000
    ]
    return values


def make_response(req: ReadRequest, sample: int) -> bytes:
    if req.slave_id != DEFAULT_SLAVE_ID or req.function != READ_HOLDING_REGISTERS:
        return exception_response(req, 0x01)

    if req.start_register == 0x2006 and req.register_count == 0x002C:
        return float32_response(req, dynamic_values(sample))

    regs = static_registers(req.start_register, req.register_count)
    if regs is not None:
        return registers_response(req, regs)

    return exception_response(req, 0x02)

"""
RJDAP-PAMM v1.0 - shared wire format and helpers.

Header layout, message codes, payloads, fragmentation and the timer maths live
here so the server and the worker can't drift apart. Standard library only.
"""

import hashlib
import logging
import struct
import zlib
from collections import namedtuple

PROTOCOL_NAME = "RJDAP-PAMM"
VERSION = 1

# Message types (RFC 3.2)
INIT          = 1    # worker -> server
INIT_ACK      = 2    # server -> worker, header carries the assigned id + epoch
HEARTBEAT     = 3    # worker -> server, payload = current interval in ms
HEARTBEAT_ACK = 4    # server -> worker, Attempt echoes the heartbeat seq
DATA          = 5    # server -> worker (TASK_DISPATCH)
TASK_RESULT   = 6    # worker -> server
ACK_RESULT    = 7    # server -> worker, also re-sent for duplicates
TASK_NACK     = 8    # server -> worker, payload = reason

NAMES = {INIT: "INIT", INIT_ACK: "INIT_ACK", HEARTBEAT: "HEARTBEAT",
         HEARTBEAT_ACK: "HEARTBEAT_ACK", DATA: "DATA", TASK_RESULT: "TASK_RESULT",
         ACK_RESULT: "ACK_RESULT", TASK_NACK: "TASK_NACK"}

NACK_STALE_EPOCH = 1
NACK_UNKNOWN_TASK = 2
NACK_MALFORMED = 3
NACK_NAMES = {NACK_STALE_EPOCH: "stale_epoch", NACK_UNKNOWN_TASK: "unknown_task",
              NACK_MALFORMED: "malformed"}

# 24-byte header, big-endian (RFC 3.1):
# magic(2) ver(1) type(1) task(4) worker(2) attempt(2) frag_idx(2) frag_cnt(2)
# payload_len(2) crc32(4) epoch(2)
HEADER = struct.Struct("!HBBIHHHHHIH")
HEADER_SIZE = HEADER.size            # 24
MAGIC = 0x5244                       # "RD"
MAX_DATAGRAM = 512
MAX_PAYLOAD = MAX_DATAGRAM - HEADER_SIZE   # 488

Message = namedtuple("Message", "msg_type worker_id task_id attempt epoch frag_index frag_count payload")


def pack(msg_type, worker_id=0, task_id=0, attempt=1, payload=b"", epoch=0,
         frag_index=0, frag_count=1):
    """Build one datagram. The CRC is computed with the checksum field set to 0."""
    if len(payload) > MAX_PAYLOAD:
        raise ValueError(f"payload {len(payload)} B > {MAX_PAYLOAD} B: use pack_fragments()")

    def build(checksum):
        return HEADER.pack(MAGIC, VERSION, msg_type, task_id & 0xFFFFFFFF, worker_id & 0xFFFF,
                           attempt & 0xFFFF, frag_index, frag_count, len(payload), checksum,
                           epoch & 0xFFFF)

    checksum = zlib.crc32(build(0) + payload) & 0xFFFFFFFF
    return build(checksum) + payload


def pack_fragments(msg_type, worker_id=0, task_id=0, attempt=1, payload=b"", epoch=0):
    """Split a message into 488-byte chunks. Small payloads give a single datagram."""
    if len(payload) <= MAX_PAYLOAD:
        return [pack(msg_type, worker_id, task_id, attempt, payload, epoch)]
    chunks = [payload[i:i + MAX_PAYLOAD] for i in range(0, len(payload), MAX_PAYLOAD)]
    return [pack(msg_type, worker_id, task_id, attempt, c, epoch, i, len(chunks))
            for i, c in enumerate(chunks)]


def unpack(data):
    """Decode a datagram, or return None if anything about it is off (caller drops it)."""
    if len(data) < HEADER_SIZE or len(data) > MAX_DATAGRAM:
        return None
    (magic, version, msg_type, task_id, worker_id, attempt,
     frag_index, frag_count, payload_len, checksum, epoch) = HEADER.unpack(data[:HEADER_SIZE])
    payload = data[HEADER_SIZE:]

    if magic != MAGIC or version != VERSION:
        return None
    if payload_len != len(payload):
        return None
    if frag_count == 0 or frag_index >= frag_count:
        return None
    zeroed = HEADER.pack(magic, version, msg_type, task_id, worker_id, attempt,
                         frag_index, frag_count, payload_len, 0, epoch)
    if (zlib.crc32(zeroed + payload) & 0xFFFFFFFF) != checksum:
        return None
    return Message(msg_type, worker_id, task_id, attempt, epoch, frag_index, frag_count, payload)


class Reassembler:
    """Collects fragments per (sender, type, task, attempt, epoch); gives up after `timeout`."""

    def __init__(self, timeout=5.0):
        self.timeout = timeout
        self.buffers = {}
        self.duplicate_fragments = 0
        self.expired = 0
        self.reassembled = 0

    def add(self, msg, sender, now):
        if msg.frag_count == 1:
            return msg
        key = (sender, msg.msg_type, msg.task_id, msg.attempt, msg.epoch)
        entry = self.buffers.get(key)
        if entry is None:
            entry = self.buffers[key] = {"count": msg.frag_count, "parts": {}, "t": now}
        if entry["count"] != msg.frag_count:
            return None
        if msg.frag_index in entry["parts"]:
            self.duplicate_fragments += 1
            return None
        entry["parts"][msg.frag_index] = msg.payload
        if len(entry["parts"]) < entry["count"]:
            return None
        del self.buffers[key]
        self.reassembled += 1
        payload = b"".join(entry["parts"][i] for i in range(entry["count"]))
        return msg._replace(payload=payload, frag_index=0, frag_count=1)

    def expire(self, now):
        for key in [k for k, e in self.buffers.items() if now - e["t"] > self.timeout]:
            del self.buffers[key]
            self.expired += 1


# Payloads (RFC 3.3)
#   DATA         start(I) end(I) target(32s)       40 B
#   TASK_RESULT  count(H) + count * match(I)
#   HEARTBEAT    interval_ms(H)
#   TASK_NACK    reason(B)

def pack_data(start, end, target):
    return struct.pack("!II32s", start, end, target)


def unpack_data(payload):
    return struct.unpack("!II32s", payload)


def pack_result(matches):
    return struct.pack("!H", len(matches)) + struct.pack(f"!{len(matches)}I", *matches)


def unpack_result(payload):
    if len(payload) < 2:
        raise ValueError("result too short")
    (count,) = struct.unpack_from("!H", payload, 0)
    if len(payload) != 2 + 4 * count:
        raise ValueError("result length does not match match count")
    return list(struct.unpack_from(f"!{count}I", payload, 2))


def pack_heartbeat(interval_ms):
    return struct.pack("!H", max(0, min(int(interval_ms), 0xFFFF)))


def unpack_heartbeat(payload):
    if len(payload) != 2:
        raise ValueError("heartbeat payload must be 2 bytes")
    return struct.unpack("!H", payload)[0]


def pack_nack(reason):
    return struct.pack("!B", reason)


def unpack_nack(payload):
    return struct.unpack("!B", payload)[0] if len(payload) == 1 else NACK_MALFORMED


class RttEstimator:
    """
    RFC 6298 style: RTO = SRTT + max(4*RTTVAR, G), clamped, doubled per timeout.
    Callers decide which samples are safe to feed in.
    """
    ALPHA = 1 / 8
    BETA = 1 / 4
    G = 0.05            # minimum margin, or a very steady link times out on normal jitter

    def __init__(self, initial_rto=1.0, min_rto=0.2, max_rto=4.0, fixed=False):
        self.min_rto, self.max_rto = min_rto, max_rto
        self.fixed = fixed              # keep the initial RTO (for the comparison runs)
        self.rto = initial_rto
        self.srtt = None
        self.rttvar = None
        self.samples = 0
        self.total = 0.0

    def sample(self, r):
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = (1 - self.BETA) * self.rttvar + self.BETA * abs(self.srtt - r)
            self.srtt = (1 - self.ALPHA) * self.srtt + self.ALPHA * r
        if not self.fixed:
            self.rto = min(max(self.srtt + max(4 * self.rttvar, self.G), self.min_rto), self.max_rto)
        self.samples += 1
        self.total += r

    def backoff(self, k):
        return min(self.rto * (2 ** k), self.max_rto)

    @property
    def mean(self):
        return self.total / self.samples if self.samples else None


class AdaptiveHeartbeat:
    """
    Our second original mechanism (RFC 5.4). Calm link -> probe less often,
    shaky link -> probe more often:
      3 stable samples in a row      I *= 1.25  (max 1 s)
      RTT spike or a missed ACK      I /= 2     (min 200 ms)
    """
    I_MIN, I_INIT, I_MAX = 0.2, 0.5, 1.0
    GROW, SHRINK, STABLE_NEEDED = 1.25, 0.5, 3
    MIN_SPIKE = 0.005       # on a very steady link RTTVAR ~ 0, so ignore jumps under 5 ms

    def __init__(self, fixed=False):
        self.fixed = fixed
        self.interval = self.I_INIT
        self.stable = 0
        self.history = [self.interval]

    def _set(self, value):
        value = round(min(max(value, self.I_MIN), self.I_MAX), 4)
        if value != self.interval and not self.fixed:
            self.interval = value
            self.history.append(value)

    def on_ack(self, rtt_sample, est):
        if est.srtt is not None and est.samples > 1 and rtt_sample > est.srtt + max(2 * est.rttvar, self.MIN_SPIKE):
            self.stable = 0
            self._set(self.interval * self.SHRINK)
            return
        self.stable += 1
        if self.stable >= self.STABLE_NEEDED:
            self.stable = 0
            self._set(self.interval * self.GROW)

    def on_miss(self):
        self.stable = 0
        self._set(self.interval * self.SHRINK)


class AdaptiveWindow:
    """
    How many tasks a worker may hold at once (RFC 5.6). To keep it busy we need
    enough tasks to cover one unloaded round trip: fastest service time seen
    divided by the average time between its results, plus two spare.
    """
    ALPHA = 1 / 16

    def __init__(self, low=4, high=16):
        self.low, self.high = low, max(low, high)
        self.size = low
        self.largest = low
        self.min_service = None
        self.gap = None
        self.last = None
        self.count = 0

    def on_service_time(self, s):
        self.min_service = s if self.min_service is None else min(self.min_service, s)

    def on_result(self, now):
        if self.last is not None:
            g = now - self.last
            self.gap = g if self.gap is None else (1 - self.ALPHA) * self.gap + self.ALPHA * g
        self.last = now
        self.count += 1
        if self.count >= self.size and self.gap and self.min_service:      # once per window
            self.count = 0
            target = round(self.min_service / self.gap) + 2
            step = (target > self.size) - (target < self.size)
            self.size = min(max(self.size + step, self.low), self.high)
            self.largest = max(self.largest, self.size)


# The server calls a worker dead after 3 intervals of silence; the extra 1.25
# covers one interval increase the server may not have heard about yet.
DEAD_FACTOR = 3 * AdaptiveHeartbeat.GROW
DEAD_MIN = 1.5          # but never sooner than this: short intervals mean a lossy link


def dead_after(interval):
    return max(DEAD_FACTOR * interval, DEAD_MIN)


# The workload: find n in [start, end] with sha256(str(n)) == target.
RANGE_SIZE = 10000


def task_probe(task_id):
    # every 10th task gets a target just outside its range, so it has no match
    start = (task_id - 1) * RANGE_SIZE
    end = start + RANGE_SIZE - 1
    return end + 1 if task_id % 10 == 0 else start + (task_id * 7919) % RANGE_SIZE


def make_task(task_id):
    start = (task_id - 1) * RANGE_SIZE
    end = start + RANGE_SIZE - 1
    return start, end, hashlib.sha256(str(task_probe(task_id)).encode()).digest()


def expected_result(task_id):
    return [] if task_id % 10 == 0 else [task_probe(task_id)]


def search(start, end, target):
    return [n for n in range(start, end + 1)
            if hashlib.sha256(str(n).encode()).digest() == target]


def make_logger(name, logfile, console_level=logging.INFO):
    """Every packet goes to the file; only the important events reach the console."""
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    logger.propagate = False

    file_handler = logging.FileHandler(logfile, mode="w", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(created).6f %(message)s"))
    file_handler.setLevel(logging.DEBUG)

    console = logging.StreamHandler()
    console.setFormatter(logging.Formatter("[%(name)s] %(message)s"))
    console.setLevel(console_level)

    logger.addHandler(file_handler)
    logger.addHandler(console)
    return logger

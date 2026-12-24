"""
RJDAP-PAMM worker (Phase 2).

Registers, heartbeats, computes tasks and resends each result until it's ACKed
(at most 6 times). Results are cached, so a repeated DATA is never recomputed.

Run:  python worker.py --label 1   (start 4 of them)
"""

import argparse
import collections
import json
import os
import queue
import socket
import threading
import time

import netsim
import protocol as P

HERE = os.path.dirname(os.path.abspath(__file__))

MAX_RESULT_RETX = 6
RTO_INIT, RTO_MIN, RTO_MAX = 1.0, 0.2, 4.0
INIT_TRIES = 12
EXIT_MISSES = 12        # unanswered heartbeats in a row before we believe the server is gone


class Worker:
    def __init__(self, args):
        self.args = args
        self.outdir = args.outdir
        os.makedirs(self.outdir, exist_ok=True)
        self.log = P.make_logger(f"worker{args.label}",
                                 os.path.join(self.outdir, f"worker_{args.label}.log"))
        seed = args.seed if args.seed is not None else os.getpid()
        self.sock = netsim.open_socket(args.sim_loss, args.sim_delay_ms, args.sim_jitter_ms,
                                       seed, on_drop=self._sim_drop)
        self.server = (args.server, args.port)

        self.wid, self.epoch = 0, 0
        self.rtt = P.RttEstimator(RTO_INIT, RTO_MIN, RTO_MAX, args.fixed_rto)
        self.hb = P.AdaptiveHeartbeat(args.fixed_heartbeat)
        self.hb_seq = 0
        self.hb_next = 0.0
        self.hb_last = None
        self.hb_unanswered = 0
        self.hb_max_gap = 0.0
        self.hb_outstanding = {}            # seq -> send time
        self.hb_changes = 1                 # history entries while the server was still answering
        self.cache = {}                     # task_id -> result payload
        self.todo = collections.deque()     # tasks received but not started
        self.pending = {}                   # results still waiting for an ACK
        self.reasm = P.Reassembler()
        self.m = collections.Counter()
        self.compute_s = 0.0
        self.t_registered = None
        self.t_last_work = None
        self.last_server_msg = time.time()
        self.t_arrival = None
        self.rxq = queue.Queue()
        self._stop = threading.Event()
        threading.Thread(target=self._rx_loop, daemon=True).start()

    def _sim_drop(self, data, addr):
        msg = P.unpack(data)
        if msg:
            self.log.debug(f"SIMLOSS {P.NAMES.get(msg.msg_type)} task={msg.task_id} attempt={msg.attempt}")

    def send(self, msg_type, task_id=0, attempt=1, payload=b""):
        for dgram in P.pack_fragments(msg_type, self.wid, task_id, attempt, payload, self.epoch):
            self.sock.sendto(dgram, self.server)
            self.m["bytes_sent"] += len(dgram)
        self.m[f"sent_{P.NAMES[msg_type]}"] += 1
        self.log.debug(f"SEND {P.NAMES[msg_type]:<13} task={task_id} worker={self.wid} "
                       f"attempt={attempt} epoch={self.epoch}")

    def _rx_loop(self):
        # Separate thread so packets are timestamped on arrival, not after the
        # main thread finishes computing - otherwise RTT samples come out too high.
        self.sock.settimeout(0.1)
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(4096)
            except socket.timeout:
                continue
            except (ConnectionResetError, OSError):
                if self._stop.is_set():
                    return
                time.sleep(0.01)
                continue
            self.rxq.put((data, addr, time.time()))

    def receive(self, timeout):
        """Next complete, valid message, or None after `timeout` seconds."""
        end = time.time() + timeout
        while True:
            try:
                data, addr, t_arr = self.rxq.get(timeout=max(end - time.time(), 0.0005))
            except queue.Empty:
                return None
            msg = P.unpack(data)
            if msg is None:
                self.m["invalid_datagrams_dropped"] += 1
                self.log.debug("DROP invalid datagram")
                continue
            self.log.debug(f"RECV {P.NAMES.get(msg.msg_type, msg.msg_type):<13} task={msg.task_id} "
                           f"worker={msg.worker_id} attempt={msg.attempt} epoch={msg.epoch}")
            msg = self.reasm.add(msg, addr, t_arr)
            if msg is not None:
                self.last_server_msg = t_arr
                self.hb_unanswered = 0
                self.t_arrival = t_arr
                return msg

    def register(self):
        self.wid, self.epoch = 0, 0
        sent = {}
        rto = self.rtt.rto
        for attempt in range(1, INIT_TRIES + 1):
            sent[attempt] = time.time()
            self.send(P.INIT, 0, attempt)
            end = time.time() + rto
            while time.time() < end:
                msg = self.receive(end - time.time())
                if msg is None or msg.msg_type != P.INIT_ACK:
                    continue
                if attempt == 1 and msg.attempt == 1:     # only trust the sample if we didn't retry
                    self.rtt.sample(self.t_arrival - sent[1])
                self.wid, self.epoch = msg.worker_id, msg.epoch
                self.m["registrations"] += 1
                self.t_registered = self.t_registered or time.time()
                self.log.info(f"registered: worker_id={self.wid} epoch={self.epoch} "
                              f"(INIT attempt {attempt}, rto={self.rtt.rto * 1000:.0f}ms)")
                self.hb_next = time.time()
                return True
            rto = min(rto * 2, RTO_MAX)
            self.m["init_retx"] += 1
        self.log.info("no INIT_ACK from server, giving up")
        return False

    def on_data(self, msg, now):
        if msg.worker_id != self.wid or msg.epoch != self.epoch:
            self.m["stale_data_ignored"] += 1
            self.log.info(f"ignoring DATA task={msg.task_id} for worker={msg.worker_id} epoch={msg.epoch}")
            return
        tid = msg.task_id
        if tid in self.cache:
            self.m["cached_resends"] += 1
            payload = self.cache[tid]
            self.log.info(f"DATA task={tid} attempt={msg.attempt} already computed -> resend cached result")
        else:
            try:
                start, end, target = P.unpack_data(msg.payload)
            except Exception:
                self.m["malformed_data"] += 1
                return
            t0 = time.perf_counter()
            matches = P.search(start, end, target)
            self.compute_s += time.perf_counter() - t0
            self.m["executions"] += 1
            payload = self.cache[tid] = P.pack_result(matches)
            self.log.debug(f"EXEC task={tid} range=[{start},{end}] matches={matches}")
        self.pending[tid] = {"attempt": msg.attempt, "payload": payload, "sent": time.time(), "retx": 0}
        self.send(P.TASK_RESULT, tid, msg.attempt, payload)
        self.t_last_work = time.time()

    def on_ack_result(self, msg):
        p = self.pending.pop(msg.task_id, None)
        if p is None:
            self.m["late_or_duplicate_acks"] += 1
            return
        self.m["acks_received"] += 1
        self.t_last_work = time.time()

    def on_hb_ack(self, msg, now):
        sent = self.hb_outstanding.pop(msg.attempt, None)
        if sent is None:
            self.m["late_hb_acks"] += 1                     # already counted as missed
            return
        r = self.t_arrival - sent
        old = self.hb.interval
        self.hb.on_ack(r, self.rtt)          # compare against the estimate before this sample
        self.rtt.sample(r)
        self.hb_changes = len(self.hb.history)
        self.m["hb_acked"] += 1
        if self.hb.interval != old:
            self.log.debug(f"HB interval {old * 1000:.0f} -> {self.hb.interval * 1000:.0f} ms "
                           f"(rtt={r * 1000:.1f}ms srtt={self.rtt.srtt * 1000:.1f}ms)")

    def on_nack(self, msg):
        reason = P.unpack_nack(msg.payload)
        self.m[f"nack_{P.NACK_NAMES.get(reason, reason)}"] += 1
        self.log.info(f"TASK_NACK {P.NACK_NAMES.get(reason, reason)} task={msg.task_id}")
        if reason == P.NACK_STALE_EPOCH:
            if msg.epoch != self.epoch:
                return                                     # about an even older session
            # the server dropped our session; anything unACKed from it is void
            self.pending.clear()
            self.hb_outstanding.clear()
            if not self.register():
                raise SystemExit(1)
        else:
            self.pending.pop(msg.task_id, None)

    def timers(self, now):
        for seq, t in list(self.hb_outstanding.items()):
            if now - t > max(self.rtt.rto, self.hb.interval):
                del self.hb_outstanding[seq]
                self.m["hb_missed"] += 1
                self.hb_unanswered += 1
                self.hb.on_miss()
                self.log.debug(f"HB seq={seq} missed -> interval {self.hb.interval * 1000:.0f} ms")
        if now >= self.hb_next:
            self.hb_seq = self.hb_seq % 0xFFFF + 1
            self.hb_outstanding[self.hb_seq] = now
            self.send(P.HEARTBEAT, 0, self.hb_seq, P.pack_heartbeat(self.hb.interval * 1000))
            self.m["hb_sent"] += 1
            self.hb_max_gap = max(self.hb_max_gap, now - (self.hb_last or now))
            self.hb_last = now
            self.hb_next = now + self.hb.interval
        for tid, p in list(self.pending.items()):
            if now - p["sent"] < self.rtt.backoff(p["retx"]):
                continue
            if p["retx"] >= MAX_RESULT_RETX:
                # stop here; if the server still needs it, it will send DATA again
                del self.pending[tid]
                self.m["result_giveups"] += 1
                self.log.info(f"GIVE UP task={tid} after {MAX_RESULT_RETX} retransmissions "
                              f"(server will re-dispatch; result stays cached)")
                continue
            p["retx"] += 1
            p["sent"] = now
            self.m["result_retransmissions"] += 1
            self.log.debug(f"RETX TASK_RESULT task={tid} attempt={p['attempt']} retx={p['retx']}")
            self.send(P.TASK_RESULT, tid, p["attempt"], p["payload"])

    def next_timer(self, now):
        due = [self.hb_next]
        due += [p["sent"] + self.rtt.backoff(p["retx"]) for p in self.pending.values()]
        due += [t + max(self.rtt.rto, self.hb.interval) for t in self.hb_outstanding.values()]
        return min(due) - now

    def run(self):
        if not self.register():
            return 1
        while True:
            now = time.time()
            silent = now - self.last_server_msg > self.args.idle_exit and self.hb_unanswered >= EXIT_MISSES
            if silent and not self.todo and not self.pending:
                break                                       # server is done (or gone)
            wait = 0 if self.todo else min(max(self.next_timer(now), 0.001), 0.1)
            msg = self.receive(wait)
            while msg is not None:              # handle everything queued before timers
                if msg.msg_type == P.DATA:
                    self.todo.append(msg)
                elif msg.msg_type == P.ACK_RESULT:
                    self.on_ack_result(msg)
                elif msg.msg_type == P.HEARTBEAT_ACK:
                    self.on_hb_ack(msg, time.time())
                elif msg.msg_type == P.TASK_NACK:
                    self.on_nack(msg)
                elif msg.msg_type == P.INIT_ACK:
                    self.m["late_init_ack"] += 1
                msg = self.receive(0) if not self.rxq.empty() else None
            self.timers(time.time())
            if self.todo:                       # one task per round, so heartbeats stay on time
                self.on_data(self.todo.popleft(), time.time())
        self.log.info("server silent, no results outstanding: exiting")
        self.write_metrics()
        self._stop.set()
        self.sock.close()
        return 0

    def write_metrics(self):
        active = ((self.t_last_work or time.time()) - self.t_registered) if self.t_registered else 0.0
        compute_ms = self.compute_s * 1000
        intervals = [round(x * 1000) for x in self.hb.history[:self.hb_changes]]
        metrics = {
            "label": self.args.label,
            "worker_id": self.wid,
            "final_epoch": self.epoch,
            "executions": self.m["executions"],
            "cached_resends": self.m["cached_resends"],
            "result_retransmissions": self.m["result_retransmissions"],
            "result_giveups": self.m["result_giveups"],
            "late_or_duplicate_acks": self.m["late_or_duplicate_acks"],
            "compute_time_ms": round(compute_ms, 1),
            "active_time_ms": round(active * 1000, 1),
            "worker_idle_time_ms": round(max(active * 1000 - compute_ms, 0), 1),
            "utilisation": round(compute_ms / (active * 1000), 3) if active > 0 else None,
            "srtt_ms": round(self.rtt.srtt * 1000, 2) if self.rtt.srtt else None,
            "rttvar_ms": round(self.rtt.rttvar * 1000, 2) if self.rtt.rttvar else None,
            "mean_rtt_ms": round(self.rtt.mean * 1000, 2) if self.rtt.mean else None,
            "final_rto_ms": round(self.rtt.rto * 1000, 1),
            "hb_interval_ms_history": intervals,
            "hb_interval_ms_min": min(intervals),
            "hb_interval_ms_max": max(intervals),
            "hb_longest_gap_ms": round(self.hb_max_gap * 1000),
            "hb_interval_ms_final": intervals[-1],
            "sim_dropped": getattr(self.sock, "dropped", 0),
            "counters": dict(self.m),
        }
        with open(os.path.join(self.outdir, f"worker_{self.args.label}_metrics.json"), "w") as f:
            json.dump(metrics, f, indent=2)
        self.log.info(f"executions={metrics['executions']} cached={metrics['cached_resends']} "
                      f"result_retx={metrics['result_retransmissions']} idle={metrics['worker_idle_time_ms']}ms "
                      f"compute={metrics['compute_time_ms']}ms hb={metrics['hb_interval_ms_history']}")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="RJDAP-PAMM Phase 2 worker")
    ap.add_argument("--label", default=str(os.getpid()),
                    help="name used ONLY for the log file; the protocol Worker ID is assigned by the server")
    ap.add_argument("--server", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--outdir", default=os.path.join(HERE, "logs"))
    ap.add_argument("--idle-exit", type=float, default=3.0,
                    help="exit after this many silent seconds (and 12 unanswered heartbeats)")
    ap.add_argument("--fixed-rto", action="store_true", help="comparison runs: always start from a 1 s timeout")
    ap.add_argument("--fixed-heartbeat", action="store_true", help="comparison runs: stay at 500 ms")
    ap.add_argument("--seed", type=int, default=None, help="seed for the simulated impairments")
    ap.add_argument("--sim-loss", type=float, default=0.0)
    ap.add_argument("--sim-delay-ms", type=float, default=0.0)
    ap.add_argument("--sim-jitter-ms", type=float, default=0.0)
    return ap.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(Worker(parse_args()).run())

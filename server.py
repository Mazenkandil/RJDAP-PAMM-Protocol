"""
RJDAP-PAMM Command Hub (Phase 2).

Registers workers, hands out tasks (window of 4-16 per worker), retransmits or
reassigns on timeout, and commits each result exactly once. See RFC sections 4-5.

Run:  python server.py   (--help for options)
"""

import argparse
import collections
import csv
import json
import os
import socket
import time

import netsim
import protocol as P

HERE = os.path.dirname(os.path.abspath(__file__))

MAX_SAME_WORKER_RETX = 1        # one retry on the same worker, then reassign
TASK_RTO_INIT, TASK_RTO_MIN, TASK_RTO_MAX = 1.0, 0.2, 5.0


class WorkerRec:
    def __init__(self, wid, addr, epoch, now, args):
        self.wid, self.addr, self.epoch = wid, addr, epoch
        self.alive = True
        self.suspect = False           # gets no new tasks until we hear from it again
        self.spoken = False            # has it sent anything besides INIT this epoch?
        self.joined = now
        self.last_seen = now
        self.hb_interval = P.AdaptiveHeartbeat.I_INIT
        self.inflight = set()
        self.rtt = P.RttEstimator(TASK_RTO_INIT, TASK_RTO_MIN, TASK_RTO_MAX, args.fixed_rto)
        self.window = P.AdaptiveWindow(args.window, args.max_window)
        self.committed = 0
        self.heartbeats = 0
        self.sessions = 1


class Task:
    def __init__(self, tid):
        self.tid = tid
        self.state = "pending"         # pending | inflight | done
        self.attempt = 0               # bumped on every dispatch, sent as Attempt Number
        self.wid = None
        self.retx = 0                  # retries to the current worker
        self.deadline = None
        self.avoid = None              # the worker that just failed it
        self.dispatches = []           # (wid, attempt, t)
        self.reassigned = False
        self.sampled = set()
        self.commit_t = None
        self.commit_wid = None
        self.commit_attempt = None
        self.result = None
        self.correct = None


class Server:
    def __init__(self, args):
        self.args = args
        self.total = args.tasks
        self.outdir = args.outdir
        os.makedirs(self.outdir, exist_ok=True)
        self.log = P.make_logger("server", os.path.join(self.outdir, "server.log"))

        self.sock = netsim.open_socket(args.sim_loss, args.sim_delay_ms, args.sim_jitter_ms,
                                       args.seed, on_drop=self._sim_drop)
        self.sock.bind((args.host, args.port))

        self.workers = {}
        self.addr_to_wid = {}
        self.next_worker_id = 1
        self.next_epoch = 1
        self.tasks = {tid: Task(tid) for tid in range(1, self.total + 1)}
        self.pending = collections.deque(range(1, self.total + 1))
        self.inflight = set()
        self.ledger = {}                        # task_id -> matches, written once per task
        self.reasm = P.Reassembler()
        self.started = False
        self.t_start = time.time()
        self.t_first_dispatch = None
        self.t_done = None

        self.m = collections.Counter()
        self.sent_by_type = collections.Counter()
        self.recv_by_type = collections.Counter()

    def _sim_drop(self, data, addr):
        msg = P.unpack(data)
        if msg:
            self.log.debug(f"SIMLOSS {P.NAMES.get(msg.msg_type)} task={msg.task_id} "
                           f"worker={msg.worker_id} attempt={msg.attempt}")

    def send_to(self, addr, msg_type, wid, epoch, task_id=0, attempt=1, payload=b""):
        for dgram in P.pack_fragments(msg_type, wid, task_id, attempt, payload, epoch):
            self.sock.sendto(dgram, addr)
            self.m["bytes_sent"] += len(dgram)
            self.m["datagrams_sent"] += 1
        self.sent_by_type[P.NAMES[msg_type]] += 1
        self.log.debug(f"SEND {P.NAMES[msg_type]:<13} task={task_id} worker={wid} "
                       f"attempt={attempt} epoch={epoch}")

    def send(self, w, msg_type, task_id=0, attempt=1, payload=b""):
        self.send_to(w.addr, msg_type, w.wid, w.epoch, task_id, attempt, payload)

    def nack(self, addr, msg, reason):
        self.m[f"nack_{P.NACK_NAMES[reason]}"] += 1
        self.log.info(f"NACK {P.NACK_NAMES[reason]} -> worker={msg.worker_id} epoch={msg.epoch} "
                      f"task={msg.task_id} ({P.NAMES.get(msg.msg_type, msg.msg_type)})")
        self.send_to(addr, P.TASK_NACK, msg.worker_id, msg.epoch, msg.task_id, msg.attempt,
                     P.pack_nack(reason))

    def dispatch(self, task, w, now):
        if task.dispatches and task.dispatches[-1][0] != w.wid:
            task.reassigned = True
            self.m["reassign_events"] += 1
            self.log.info(f"REASSIGN task={task.tid} worker {task.dispatches[-1][0]} -> {w.wid}")
        task.attempt += 1
        task.retx = 0
        task.wid = w.wid
        task.state = "inflight"
        task.avoid = None
        task.deadline = now + w.rtt.rto
        task.dispatches.append((w.wid, task.attempt, now))
        w.inflight.add(task.tid)
        self.inflight.add(task.tid)
        if self.t_first_dispatch is None:
            self.t_first_dispatch = now
        self.m["dispatches"] += 1
        self.send(w, P.DATA, task.tid, task.attempt, P.pack_data(*P.make_task(task.tid)))

    def retransmit(self, task, w, now):
        task.attempt += 1
        task.retx += 1
        task.deadline = now + w.rtt.backoff(task.retx)
        task.dispatches.append((w.wid, task.attempt, now))
        self.m["retransmitted_dispatches"] += 1
        self.log.info(f"RETX DATA task={task.tid} worker={w.wid} attempt={task.attempt} "
                      f"rto={w.rtt.backoff(task.retx) * 1000:.0f}ms")
        self.send(w, P.DATA, task.tid, task.attempt, P.pack_data(*P.make_task(task.tid)))

    def release(self, task, avoid):
        """Take a task back from its worker and put it at the front of the queue."""
        w = self.workers.get(task.wid)
        if w:
            w.inflight.discard(task.tid)
        self.inflight.discard(task.tid)
        if task.state == "done":
            return
        task.state = "pending"
        task.deadline = None
        task.avoid = avoid
        self.pending.appendleft(task.tid)

    def dispatch_all(self, now):
        if not self.started:
            return
        while self.pending:
            task = self.tasks[self.pending[0]]
            if task.state != "pending":            # a late result committed it while queued
                self.pending.popleft()
                continue
            free = [w for w in self.workers.values()
                    if w.alive and w.spoken and not w.suspect and len(w.inflight) < w.window.size]
            if not free:
                return
            preferred = [w for w in free if w.wid != task.avoid] or free
            w = min(preferred, key=lambda x: (len(x.inflight), x.wid))
            self.pending.popleft()
            self.dispatch(task, w, now)

    def check_timers(self, now):
        for tid in [t for t in self.inflight if self.tasks[t].deadline <= now]:
            task = self.tasks[tid]
            w = self.workers[task.wid]
            self.m["task_timeouts"] += 1
            silent = now - w.last_seen > max(w.rtt.rto, 1.5 * w.hb_interval)
            if silent and not w.suspect:
                w.suspect = True
                self.log.info(f"SUSPECT worker={w.wid}: silent for {(now - w.last_seen) * 1000:.0f}ms")
            if w.alive and not w.suspect and task.retx < MAX_SAME_WORKER_RETX:
                self.retransmit(task, w, now)
            else:
                # Nothing heard since we retried: assume it's gone and stop feeding it,
                # otherwise the freed slot would go straight to a dead worker.
                if not w.suspect and w.last_seen < task.dispatches[-1][2]:
                    w.suspect = True
                    self.log.info(f"SUSPECT worker={w.wid}: no reply since retransmission of task {tid}")
                self.log.info(f"TIMEOUT task={tid} worker={w.wid} -> requeue for reassignment")
                self.release(task, avoid=w.wid)

        for w in self.workers.values():
            if w.alive and w.spoken and now - w.last_seen > P.dead_after(w.hb_interval):
                self.declare_dead(w, now, "heartbeat timeout")

    def declare_dead(self, w, now, why):
        w.alive = False
        self.m["workers_declared_dead"] += 1
        held = sorted(w.inflight)
        self.log.info(f"DEAD worker={w.wid} epoch={w.epoch} ({why}, silent "
                      f"{(now - w.last_seen) * 1000:.0f}ms) -> reassigning {len(held)} tasks {held}")
        for tid in held:
            self.release(self.tasks[tid], avoid=w.wid)

    def current_worker(self, msg, addr):
        """Epoch check: only the worker's current, live session is accepted."""
        w = self.workers.get(msg.worker_id)
        if w is None or not w.alive or msg.epoch != w.epoch:
            self.nack(addr, msg, P.NACK_STALE_EPOCH)
            return None
        w.addr = addr
        w.last_seen = time.time()
        w.spoken = True
        if w.suspect:
            w.suspect = False
            self.log.info(f"worker={w.wid} is talking again, no longer suspect")
        return w

    def on_init(self, msg, addr, now):
        wid = self.addr_to_wid.get(addr)
        w = self.workers.get(wid)
        if w and not w.spoken:
            # our INIT_ACK got lost - give it the same identity again
            self.m["duplicate_init"] += 1
            w.alive, w.last_seen = True, now
            self.send_to(addr, P.INIT_ACK, w.wid, w.epoch, attempt=msg.attempt)
            return
        epoch = self.next_epoch
        self.next_epoch += 1
        if w:                                          # same socket reconnecting
            if w.alive:
                self.declare_dead(w, now, "re-registered")
            w.epoch, w.alive, w.spoken, w.suspect = epoch, True, False, False
            w.last_seen = now
            w.hb_interval = P.AdaptiveHeartbeat.I_INIT
            w.sessions += 1
            self.m["reregistrations"] += 1
            self.log.info(f"worker {w.wid} re-registered from {addr[0]}:{addr[1]} -> new epoch={epoch}")
        else:
            wid = self.next_worker_id
            self.next_worker_id += 1
            w = self.workers[wid] = WorkerRec(wid, addr, epoch, now, self.args)
            self.addr_to_wid[addr] = wid
            self.log.info(f"worker joined from {addr[0]}:{addr[1]} -> worker_id={wid} epoch={epoch}")
        self.send_to(addr, P.INIT_ACK, w.wid, w.epoch, attempt=msg.attempt)

    def on_result(self, w, msg, addr, now):
        tid = msg.task_id
        self.m["results_received"] += 1
        task = self.tasks.get(tid)
        if task is None:
            self.nack(addr, msg, P.NACK_UNKNOWN_TASK)
            return
        try:
            matches = P.unpack_result(msg.payload)
        except Exception:
            self.nack(addr, msg, P.NACK_MALFORMED)
            return

        if tid in self.ledger:
            # already committed: drop it, but ACK again so the worker stops resending
            self.m["duplicate_results_dropped"] += 1
            self.sample_rtt(task, w, msg.attempt, now)
            w.inflight.discard(tid)
            self.log.info(f"DUP result task={tid} worker={w.wid} attempt={msg.attempt} "
                          f"(committed by worker {task.commit_wid}) -> dropped, re-ACK")
            self.send(w, P.ACK_RESULT, tid, msg.attempt)
            return

        if matches != P.expected_result(tid):
            self.m["incorrect_results"] += 1
            self.nack(addr, msg, P.NACK_MALFORMED)
            return

        self.ledger[tid] = matches
        self.m["commits"] += 1
        task.state, task.commit_t, task.commit_wid = "done", now, w.wid
        task.commit_attempt, task.result, task.correct = msg.attempt, matches, True
        w.committed += 1
        self.inflight.discard(tid)
        for holder in {task.wid, w.wid}:
            if holder in self.workers:
                self.workers[holder].inflight.discard(tid)

        self.sample_rtt(task, w, msg.attempt, now)
        w.window.on_result(now)

        self.send(w, P.ACK_RESULT, tid, msg.attempt)
        n = len(self.ledger)
        if n % 50 == 0 or n == self.total:
            self.log.info(f"PROGRESS {n}")

    def sample_rtt(self, task, w, attempt, now):
        """
        The result echoes the Attempt of the DATA copy it answers, so we always know
        which send to time it from - no need for Karn's rule. One sample per attempt.
        """
        if attempt in task.sampled:
            return
        for wid, att, t in task.dispatches:
            if wid == w.wid and att == attempt:
                task.sampled.add(attempt)
                w.rtt.sample(now - t)
                w.window.on_service_time(now - t)
                return

    def handle(self, msg, addr, now):
        name = P.NAMES.get(msg.msg_type, str(msg.msg_type))
        self.recv_by_type[name] += 1
        self.log.debug(f"RECV {name:<13} task={msg.task_id} worker={msg.worker_id} "
                       f"attempt={msg.attempt} epoch={msg.epoch} frag={msg.frag_index}/{msg.frag_count} "
                       f"from={addr[0]}:{addr[1]}")
        msg = self.reasm.add(msg, addr, now)
        if msg is None:
            return

        if msg.msg_type == P.INIT:
            self.on_init(msg, addr, now)
            return
        if msg.msg_type not in (P.HEARTBEAT, P.TASK_RESULT):
            self.m["unexpected_type"] += 1
            return
        w = self.current_worker(msg, addr)
        if w is None:
            return
        if msg.msg_type == P.HEARTBEAT:
            try:
                w.hb_interval = P.unpack_heartbeat(msg.payload) / 1000.0 or w.hb_interval
            except ValueError:
                self.nack(addr, msg, P.NACK_MALFORMED)
                return
            w.heartbeats += 1
            self.send(w, P.HEARTBEAT_ACK, 0, msg.attempt)
        else:
            self.on_result(w, msg, addr, now)

    def loop_once(self):
        # Read everything that's already queued before looking at timers. After a
        # scheduling hiccup the answers are usually sitting in the buffer, and
        # checking timers first would fire a burst of pointless retransmissions.
        timeout = 0.02
        for _ in range(256):
            self.sock.settimeout(timeout)
            try:
                data, addr = self.sock.recvfrom(4096)
            except socket.timeout:
                break
            except (ConnectionResetError, OSError):
                break
            timeout = 0.0005
            now = time.time()
            self.m["bytes_received"] += len(data)
            msg = P.unpack(data)
            if msg is None:
                self.m["invalid_datagrams_dropped"] += 1
                self.log.debug(f"DROP invalid datagram ({len(data)} B) from {addr[0]}:{addr[1]}")
            else:
                self.handle(msg, addr, now)
        now = time.time()
        if not self.started:
            self.check_start(now)
        if self.t_done is None:
            self.check_timers(now)
            self.dispatch_all(now)
        self.reasm.expire(now)

    def check_start(self, now):
        ready = [w for w in self.workers.values() if w.alive and w.spoken]
        if len(ready) >= self.args.min_workers:
            self.started = True
            self.log.info("enough workers registered, dispatching")
        elif ready and now - min(w.joined for w in self.workers.values()) > self.args.start_timeout:
            self.started = True             # don't wait forever for a worker that never made it
            self.log.info(f"START with only {len(ready)} of {self.args.min_workers} workers")

    def run(self):
        a = self.args
        self.log.info(f"{P.PROTOCOL_NAME} v{P.VERSION} server on UDP {a.host}:{a.port}, {self.total} tasks, "
                      f"window={a.window}-{a.max_window}, waiting for {a.min_workers} workers "
                      f"(sim loss={a.sim_loss} delay={a.sim_delay_ms}ms jitter={a.sim_jitter_ms}ms seed={a.seed})")
        deadline = time.time() + a.max_runtime
        while len(self.ledger) < self.total and time.time() < deadline:
            self.loop_once()
        self.t_done = time.time()
        ok = len(self.ledger) == self.total
        self.log.info(f"all {self.total} tasks completed" if ok else
                      f"GAVE UP after {a.max_runtime}s with {len(self.ledger)}/{self.total} tasks")

        # stay up a bit so late duplicates still get ACKed and workers can exit cleanly
        linger_end = time.time() + a.linger
        while time.time() < linger_end:
            self.loop_once()
        self.write_outputs(ok)
        self.sock.close()
        return 0 if ok else 1

    def write_outputs(self, ok):
        t0 = self.t_first_dispatch or self.t_start
        last_commit = max((t.commit_t for t in self.tasks.values() if t.commit_t), default=t0)
        reassigned = sum(t.reassigned for t in self.tasks.values())
        metrics = {
            "protocol": f"{P.PROTOCOL_NAME} v{P.VERSION}",
            "completed": ok,
            "tasks_total": self.total,
            "tasks_committed": len(self.ledger),
            "double_commits": self.m["commits"] - len(self.ledger),   # should always be 0
            "total_completion_time_ms": round((last_commit - t0) * 1000, 1),
            "reassigned_task_count": reassigned,
            "duplicate_results_dropped": self.m["duplicate_results_dropped"],
            "window": self.args.window,
            "max_window": self.args.max_window,
            "largest_window_used": max((w.window.largest for w in self.workers.values()), default=0),
            "fixed_rto": self.args.fixed_rto,
            "seed": self.args.seed,
            "sim_loss": self.args.sim_loss,
            "sim_delay_ms": self.args.sim_delay_ms,
            "sim_jitter_ms": self.args.sim_jitter_ms,
            "max_attempt": max((t.attempt for t in self.tasks.values()), default=0),
            "counters": dict(self.m),
            "sent_by_type": dict(self.sent_by_type),
            "recv_by_type": dict(self.recv_by_type),
            "fragments": {"reassembled": self.reasm.reassembled,
                          "duplicate_fragments": self.reasm.duplicate_fragments,
                          "expired_buffers": self.reasm.expired},
            "workers": {
                str(w.wid): {"addr": f"{w.addr[0]}:{w.addr[1]}", "epoch": w.epoch, "alive": w.alive,
                             "sessions": w.sessions, "tasks_committed": w.committed,
                             "heartbeats": w.heartbeats,
                             "window": w.window.size,
                             "last_hb_interval_ms": round(w.hb_interval * 1000),
                             "task_srtt_ms": round(w.rtt.srtt * 1000, 2) if w.rtt.srtt else None,
                             "task_rto_ms": round(w.rtt.rto * 1000, 1),
                             "mean_service_time_ms": round(w.rtt.mean * 1000, 2) if w.rtt.mean else None}
                for w in self.workers.values()},
        }
        with open(os.path.join(self.outdir, "server_metrics.json"), "w") as f:
            json.dump(metrics, f, indent=2)

        with open(os.path.join(self.outdir, "tasks.csv"), "w", newline="") as f:
            wr = csv.writer(f)
            wr.writerow(["task_id", "committed_by_worker", "commit_attempt", "dispatch_count",
                         "workers_tried", "reassigned", "first_dispatch_ms", "commit_ms",
                         "latency_ms", "match_count", "correct"])
            for t in self.tasks.values():
                first = t.dispatches[0][2] if t.dispatches else None
                wr.writerow([
                    t.tid, t.commit_wid, t.commit_attempt, len(t.dispatches),
                    "|".join(str(x) for x in dict.fromkeys(d[0] for d in t.dispatches)),
                    int(t.reassigned),
                    round((first - t0) * 1000, 2) if first else "",
                    round((t.commit_t - t0) * 1000, 2) if t.commit_t else "",
                    round((t.commit_t - first) * 1000, 2) if t.commit_t and first else "",
                    len(t.result) if t.result is not None else "",
                    int(bool(t.correct))])
        self.log.info(f"metrics: completion={metrics['total_completion_time_ms']}ms "
                      f"reassigned={reassigned} dup_dropped={metrics['duplicate_results_dropped']} "
                      f"retx={self.m['retransmitted_dispatches']} dead={self.m['workers_declared_dead']}")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="RJDAP-PAMM Phase 2 Command Hub")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--tasks", type=int, default=1000)
    ap.add_argument("--min-workers", type=int, default=4, help="wait for this many workers before dispatching")
    ap.add_argument("--start-timeout", type=float, default=10.0, help="then start with whoever is there")
    ap.add_argument("--window", type=int, default=4, help="starting (and smallest) window per worker")
    ap.add_argument("--max-window", type=int, default=16, help="set equal to --window for a fixed window")
    ap.add_argument("--fixed-rto", action="store_true", help="comparison runs: always start from a 1 s timeout")
    ap.add_argument("--outdir", default=os.path.join(HERE, "logs"))
    ap.add_argument("--linger", type=float, default=2.0, help="seconds to keep serving after the last commit")
    ap.add_argument("--max-runtime", type=float, default=300.0)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--sim-loss", type=float, default=0.0, help="Windows/no-netem: drop prob. of OUTGOING datagrams")
    ap.add_argument("--sim-delay-ms", type=float, default=0.0, help="Windows/no-netem: delay of OUTGOING datagrams")
    ap.add_argument("--sim-jitter-ms", type=float, default=0.0)
    return ap.parse_args(argv)


if __name__ == "__main__":
    raise SystemExit(Server(parse_args()).run())

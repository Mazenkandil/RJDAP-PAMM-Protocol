"""
UDP socket helpers and a seeded stand-in for netem.

Windows has no netem, so ImpairedSocket drops or delays packets just before
sendto(). A loopback capture then sees the same thing netem would produce.
On Linux the real experiments use tc/netem instead (see run_experiments.sh).
"""

import heapq
import random
import socket
import threading
import time


def make_udp_socket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Stop Windows from turning an ICMP "port unreachable" into an error on the next recvfrom().
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except OSError:
            pass
    return sock


class ImpairedSocket:
    """Egress loss and delay (+/- jitter). Delayed packets are released by a background thread."""

    def __init__(self, sock, loss=0.0, delay_ms=0.0, jitter_ms=0.0, seed=0, on_drop=None):
        self.sock = sock
        self.loss = loss
        self.delay = delay_ms / 1000.0
        self.jitter = jitter_ms / 1000.0
        self.rng = random.Random(seed)
        self.on_drop = on_drop
        self.dropped = 0
        self.delayed = 0
        self._heap = []
        self._seq = 0
        self._cond = threading.Condition()
        self._closed = False
        self._thread = None
        if self.delay > 0 or self.jitter > 0:
            self._thread = threading.Thread(target=self._release_loop, daemon=True)
            self._thread.start()

    def sendto(self, data, addr):
        if self.loss > 0 and self.rng.random() < self.loss:
            self.dropped += 1
            if self.on_drop:
                self.on_drop(data, addr)
            return len(data)
        if self._thread is None:
            return self.sock.sendto(data, addr)
        hold = self.delay + (self.rng.uniform(-self.jitter, self.jitter) if self.jitter else 0.0)
        due = time.monotonic() + max(hold, 0.0)
        with self._cond:
            self._seq += 1
            heapq.heappush(self._heap, (due, self._seq, data, addr))
            self.delayed += 1
            self._cond.notify()
        return len(data)

    def _release_loop(self):
        while True:
            with self._cond:
                while not self._closed and (not self._heap or self._heap[0][0] > time.monotonic()):
                    timeout = None if not self._heap else max(self._heap[0][0] - time.monotonic(), 0)
                    self._cond.wait(timeout)
                if self._closed:
                    return
                _, _, data, addr = heapq.heappop(self._heap)
            try:
                self.sock.sendto(data, addr)
            except OSError:
                pass

    def close(self):
        with self._cond:
            self._closed = True
            self._cond.notify()
        self.sock.close()

    def __getattr__(self, name):
        return getattr(self.sock, name)


def open_socket(loss=0.0, delay_ms=0.0, jitter_ms=0.0, seed=0, on_drop=None):
    sock = make_udp_socket()
    if loss or delay_ms or jitter_ms:
        return ImpairedSocket(sock, loss, delay_ms, jitter_ms, seed, on_drop)
    return sock

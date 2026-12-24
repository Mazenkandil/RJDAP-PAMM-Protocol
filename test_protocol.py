"""
Unit tests for the wire format and the reliability helpers.

Run:  python -m unittest test_protocol -v
"""

import random
import socket
import unittest

import netsim
import protocol as P


class HeaderTests(unittest.TestCase):
    def test_header_is_24_bytes(self):
        self.assertEqual(P.HEADER_SIZE, 24)

    def test_rfc_sample_init(self):
        # sample packet from RFC 3.4
        self.assertEqual(P.pack(P.INIT).hex(), "5244010100000000000000010000000100006" "4c4119c0000")

    def test_rfc_sample_data(self):
        # sample packet from RFC 3.4: task 105 to worker 3, epoch 7
        import hashlib
        payload = P.pack_data(10000, 20000, hashlib.sha256(b"15000").digest())
        d = P.pack(P.DATA, worker_id=3, task_id=105, attempt=1, payload=payload, epoch=7)
        self.assertEqual(d[:24].hex(), "524401050000006900030001000000010028" "5c1e4895" "0007")
        self.assertEqual(len(d), 64)

    def test_roundtrip(self):
        d = P.pack(P.TASK_RESULT, 9, 123456, 3, P.pack_result([42, 7]), 11)
        m = P.unpack(d)
        self.assertEqual((m.msg_type, m.worker_id, m.task_id, m.attempt, m.epoch), (P.TASK_RESULT, 9, 123456, 3, 11))
        self.assertEqual(P.unpack_result(m.payload), [42, 7])

    def test_corruption_is_dropped(self):
        d = bytearray(P.pack(P.DATA, 1, 1, 1, P.pack_data(*P.make_task(1)), 1))
        for pos in (0, 3, 10, 30, len(d) - 1):
            bad = bytearray(d)
            bad[pos] ^= 0x01
            self.assertIsNone(P.unpack(bytes(bad)), f"bit flip at byte {pos} not detected")

    def test_bad_length_version_magic(self):
        d = P.pack(P.HEARTBEAT, 1, 0, 1, P.pack_heartbeat(500), 1)
        self.assertIsNone(P.unpack(d[:-1]))
        self.assertIsNone(P.unpack(d + b"x"))
        self.assertIsNone(P.unpack(b"\x00" * 10))
        self.assertIsNone(P.unpack(b"\x00" * 600))

    def test_payload_limit(self):
        with self.assertRaises(ValueError):
            P.pack(P.TASK_RESULT, payload=b"x" * 489)
        self.assertEqual(len(P.pack(P.TASK_RESULT, payload=b"x" * 488)), 512)


class FragmentationTests(unittest.TestCase):
    def test_large_result_fragments_and_reassembles_out_of_order_with_dups(self):
        matches = list(range(1000, 1300))                  # 1202-byte payload -> 3 fragments
        payload = P.pack_result(matches)
        dgrams = P.pack_fragments(P.TASK_RESULT, 2, 77, 1, payload, 5)
        self.assertEqual(len(dgrams), 3)
        self.assertTrue(all(len(d) <= P.MAX_DATAGRAM for d in dgrams))
        msgs = [P.unpack(d) for d in dgrams]
        rng = random.Random(1)
        stream = msgs + [msgs[0], msgs[2]]                 # add duplicates, then shuffle
        rng.shuffle(stream)
        r = P.Reassembler()
        out = [m for m in (r.add(x, "peer", 0.0) for x in stream) if m is not None]
        self.assertEqual(len(out), 1)
        self.assertEqual(P.unpack_result(out[0].payload), matches)
        self.assertGreaterEqual(r.duplicate_fragments, 1)

    def test_missing_fragment_expires(self):
        dgrams = P.pack_fragments(P.TASK_RESULT, 2, 77, 1, P.pack_result(list(range(300))), 5)
        r = P.Reassembler(timeout=1.0)
        for d in dgrams[:-1]:
            self.assertIsNone(r.add(P.unpack(d), "peer", 0.0))
        r.expire(2.0)
        self.assertEqual(r.expired, 1)
        self.assertEqual(r.buffers, {})

    def test_small_message_single_datagram(self):
        self.assertEqual(len(P.pack_fragments(P.DATA, payload=P.pack_data(*P.make_task(5)))), 1)

    def test_fragments_over_real_udp(self):
        rx = netsim.make_udp_socket()
        rx.bind(("127.0.0.1", 0))
        rx.settimeout(2)
        tx = netsim.make_udp_socket()
        payload = P.pack_result(list(range(500)))
        for d in reversed(P.pack_fragments(P.TASK_RESULT, 1, 9, 1, payload, 1)):
            tx.sendto(d, rx.getsockname())
        r, out = P.Reassembler(), None
        while out is None:
            data, addr = rx.recvfrom(4096)
            out = r.add(P.unpack(data), addr, 0.0)
        self.assertEqual(P.unpack_result(out.payload), list(range(500)))
        rx.close()
        tx.close()


class TimerTests(unittest.TestCase):
    def test_rto_formula(self):
        e = P.RttEstimator(1.0, 0.01, 10)
        e.sample(0.100)
        self.assertAlmostEqual(e.srtt, 0.100)
        self.assertAlmostEqual(e.rttvar, 0.050)
        self.assertAlmostEqual(e.rto, 0.300)
        e.sample(0.200)
        self.assertAlmostEqual(e.rttvar, 0.75 * 0.05 + 0.25 * 0.1)
        self.assertAlmostEqual(e.srtt, 0.875 * 0.1 + 0.125 * 0.2)

    def test_rto_clamp_and_backoff(self):
        e = P.RttEstimator(1.0, 0.2, 4.0)
        e.sample(0.001)
        self.assertEqual(e.rto, 0.2)
        self.assertEqual(e.backoff(1), 0.4)
        self.assertEqual(e.backoff(10), 4.0)

    def test_adaptive_heartbeat(self):
        e, hb = P.RttEstimator(), P.AdaptiveHeartbeat()
        for _ in range(30):                                # steady link: grows to the max
            e.sample(0.01)
            hb.on_ack(0.01, e)
        self.assertEqual(hb.interval, P.AdaptiveHeartbeat.I_MAX)
        hb.on_miss()
        self.assertEqual(hb.interval, P.AdaptiveHeartbeat.I_MAX / 2)
        hb.on_ack(0.5, e)                                  # spike
        self.assertEqual(hb.interval, P.AdaptiveHeartbeat.I_MAX / 4)
        for _ in range(5):
            hb.on_miss()
        self.assertEqual(hb.interval, P.AdaptiveHeartbeat.I_MIN)


class PayloadTests(unittest.TestCase):
    def test_malformed_result_rejected(self):
        with self.assertRaises(ValueError):
            P.unpack_result(b"\x00\x02\x00\x00\x00\x01")    # claims 2 matches, has 1

    def test_task_generator_matches_search(self):
        for tid in (1, 9, 10, 11, 20):
            self.assertEqual(P.search(*P.make_task(tid)), P.expected_result(tid))

    def test_nack_and_heartbeat_payloads(self):
        self.assertEqual(P.unpack_nack(P.pack_nack(P.NACK_STALE_EPOCH)), P.NACK_STALE_EPOCH)
        self.assertEqual(P.unpack_heartbeat(P.pack_heartbeat(750)), 750)


class ImpairmentTests(unittest.TestCase):
    def test_seeded_loss_is_reproducible(self):
        def drops(seed):
            s = netsim.ImpairedSocket(socket.socket(socket.AF_INET, socket.SOCK_DGRAM), loss=0.1, seed=seed)
            for _ in range(1000):
                s.sendto(b"x", ("127.0.0.1", 9))
            s.close()
            return s.dropped
        self.assertEqual(drops(7), drops(7))
        self.assertTrue(60 < drops(7) < 140)


class TestAdaptiveWindow(unittest.TestCase):
    def run_link(self, rtt, compute, results=400, high=16):
        """A worker that is either limited by its window or by its own speed."""
        w, now = P.AdaptiveWindow(4, high), 0.0
        for _ in range(results):
            w.on_service_time(rtt + compute)
            now += max(compute, (rtt + compute) / w.size)
            w.on_result(now)
        return w.size

    def test_fast_link_keeps_the_minimum(self):
        self.assertEqual(self.run_link(0.0005, 0.02), 4)

    def test_slow_link_grows_to_cover_the_round_trip(self):
        self.assertIn(self.run_link(0.150, 0.02), (9, 10, 11))

    def test_never_exceeds_the_cap(self):
        self.assertEqual(self.run_link(1.0, 0.02), 16)
        self.assertEqual(self.run_link(1.0, 0.02, high=4), 4)


class TestDeadTimer(unittest.TestCase):
    def test_floor_and_scaling(self):
        self.assertEqual(P.dead_after(0.2), 1.5)
        self.assertAlmostEqual(P.dead_after(1.0), 3.75)


class TestSteadyLink(unittest.TestCase):
    def test_tiny_jitter_is_not_a_spike(self):
        e, hb = P.RttEstimator(), P.AdaptiveHeartbeat()
        for i in range(60):
            r = 0.158 + (0.002 if i % 10 == 0 else 0)
            hb.on_ack(r, e)
            e.sample(r)
        self.assertEqual(hb.interval, P.AdaptiveHeartbeat.I_MAX)

    def test_rto_keeps_a_margin(self):
        e = P.RttEstimator()
        for _ in range(100):
            e.sample(0.180)
        self.assertAlmostEqual(e.rto, 0.230, places=3)

    def test_fixed_mode_does_not_adapt(self):
        e, hb = P.RttEstimator(fixed=True), P.AdaptiveHeartbeat(fixed=True)
        e.sample(0.01)
        hb.on_miss()
        self.assertEqual((e.rto, hb.interval), (1.0, 0.5))


if __name__ == "__main__":
    unittest.main(verbosity=2)

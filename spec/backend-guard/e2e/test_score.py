import pathlib, random, sys, unittest
sys.path.insert(0, str(pathlib.Path(__file__).parent))
from types import SimpleNamespace
from score import check, exact_reject_ratio, last_over, peak, split_problem, strict_from, write_after
import t5, t8


class Score(unittest.TestCase):
    def test_peak(self):
        self.assertEqual(peak([]), 0)
        self.assertEqual(peak([(0, 5), (5, 9)]), 1)
        self.assertEqual(peak([(0, 5), (4, 9), (4, 4.5)]), 3)

    def test_exact(self):
        self.assertEqual(exact_reject_ratio([0, 0, 0], [1, 1, 1], 2, 0), 1 / 3)
        self.assertEqual(exact_reject_ratio([0, 0, 0], [1, 1, 1], 2, 1.2), 0)
        self.assertEqual(exact_reject_ratio([0, 0, 0], [1, 1, 1], 2, 0.5), 1 / 3)
        rnd, t, a = random.Random(1), 0, []
        for _ in range(20000):
            t += rnd.expovariate(35); a.append(t)
        self.assertEqual(exact_reject_ratio(a, [0.2] * len(a), 50, 1), 0)          # 14% load
        self.assertAlmostEqual(exact_reject_ratio(a, [0.2] * len(a), 7, 0), 0.2489, delta=0.01)  # Erlang B, 7 slots, 7 erlang

    def test_check(self):
        good = ({"a": (0, 2, 200), "b": (0, 1, 429)}, {"a": (0, 2)}, {"a": (0.5, 1.5)})
        self.assertEqual(check(*good, 1), [])
        self.assertIn("peak", check({"a": (0, 2, 200), "c": (0, 2, 200)}, {"a": (0, 2), "c": (1, 2)}, {"a": (0, 1), "c": (1, 2)}, 1)[0])
        self.assertTrue(check(good[0], {**good[1], "b": (0, 1)}, good[2], 9))
        self.assertTrue(check(good[0], good[1], {"x": (0, 1)}, 9))
        self.assertTrue(check({"a": (0, 1, 503)}, good[1], good[2], 9))
        self.assertEqual(check({"a": (0, 1, 504)}, good[1], good[2], 9, {"a": 504}), [])
        self.assertTrue(check(good[0], good[1], good[2], 9, {"a": 504}))
        self.assertTrue(check(good[0], {"a": (0, None)}, good[2], 9))
        self.assertTrue(check({}, {}, {}, 9))

    def test_split(self):
        """One node (first list) lost Redis with 2 slots of its own; the limit is 3."""
        long = (0, 9)
        self.assertIsNone(split_problem([long] * 2, [long] * 3, 3, 2))       # 5 in all, 2 of them its own
        self.assertIsNone(split_problem([long] * 3, [], 3, 2))               # more than its own, but within the limit
        self.assertIn("others", split_problem([], [long] * 4, 3, 2))         # nobody may add to the limit but the node itself
        self.assertIn("others", split_problem([long], [long] * 3 + [(5, 6)], 3, 2))
        self.assertIn("cut node", split_problem([long] * 3, [long], 3, 2))
        self.assertIsNone(split_problem([(0, 5)] * 3, [(5, 9)] * 3, 3, 2))   # an end comes before a start

    def test_strict_from(self):
        self.assertEqual(strict_from(100, 100.2, 2, 1), 101.2)               # its first write counts, not the 2 s
        self.assertEqual(strict_from(100, 101.8, 2, 1), 102)
        self.assertEqual(strict_from(100, None, 2, 1), 102)

    def test_last_over(self):
        self.assertEqual(last_over([(0, 5), (1, 4), (2, 9)], 2, 0), 4)
        self.assertIsNone(last_over([(0, 5), (1, 4), (2, 9)], 2, 4.5))
        self.assertIsNone(last_over([(0, 5), (5, 9)], 1, 0))

    def test_cut_window(self):
        # by design: report within 0.5, loop 0.1, a request 0.2. 50 fresh ones elsewhere plus 1 on the cut node, later than that
        self.assertLessEqual(strict_from(100, 100.2, t8.SETTLE, t8.DRAIN), 101 + 1e-6)

    def test_close_killed(self):
        def run(sent, done):
            x = SimpleNamespace(kong={"a": (9, None)}, pids={"a": 7}, backend={},
                                client={"a": (9, 10.045, "reset"), "b": (sent, done, "reset")})
            return sorted(t5.close_killed(x, 7, 10, closed))
        closed = 10.004
        self.assertEqual(run(10.003, 10.005), ["a", "b"])                    # sent while the sockets were being closed
        self.assertEqual(run(10.030, 10.031), ["a"])                         # after that, even if a was seen late
        self.assertEqual(run(9.9, 10.2), ["a"])
        self.assertEqual(run(9.9, 9.97), ["a"])                              # broke before the kill
        self.assertEqual(run(9.9, 10.0), ["a", "b"])

        def held(done):                                                      # a request that the killed worker had logged
            x = SimpleNamespace(kong={"a": (9, None)}, pids={"a": 7}, backend={}, client={"a": (9, done, "reset")})
            return sorted(t5.close_killed(x, 7, 10, closed))
        self.assertEqual(held(9.97), [])                                     # broke before the kill
        self.assertEqual(held(10.0), ["a"])
        self.assertEqual(held(10.2), [])

    def test_wrote_at(self):
        log = """OK
100.150000 [0 203.0.113.2:4000] "evalsha" "ab" "1" "k" "n1" "50"
100.200000 [0 lua] "TIME"
100.200001 [0 lua] "HSET" "k" "n2" "5|1|0|7|105200"
100.200002 [0 lua] "HSET" "other" "n1" "5|1|0|7|105200"
100.210000 [0 lua] "HSET" "k" "n1" "5|1|0|7|105210"
100.710000 [0 lua] "HSET" "k" "n1" "5|1|0|8|105710"
""".splitlines(True)
        self.assertEqual(t8.wrote_at(log, "k", "n1"), 100.21)               # the first one, whenever we look
        self.assertIsNone(t8.wrote_at(log, "k", "n3"))
        self.assertIsNone(t8.wrote_at([], "k", "n1"))

    def test_output(self):
        m = t8.Output(["sh", "-c", "i=0; while [ $i -lt 20000 ]; do echo $i; i=$((i+1)); done"])
        while not m.ended():
            seen = list(m.lines)                                             # a look while the command writes loses nothing
            self.assertEqual(seen, [f"{i}\n" for i in range(len(seen))])
        m.stop()
        self.assertEqual(m.lines, [f"{i}\n" for i in range(20000)])

    def test_write_after(self):
        self.assertEqual(write_after(["", "9500", "9500", "11250", "12000"], 10), 1.25)
        self.assertEqual(write_after(["10100"], 10), 0.1)                    # the first poll already sees the new owner
        self.assertIsNone(write_after(["9500", "9900"], 10))


if __name__ == "__main__":
    unittest.main()

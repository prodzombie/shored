import itertools
import unittest

import compare


class Comparisons(unittest.TestCase):
    def test_balanced_pairs(self):
        for variants in [("a", "b"), ("a", "b", "c", "d")]:
            orders = [compare.order(variants, block) for block in range(12)]
            for position in range(len(variants)):
                for name in variants:
                    self.assertEqual(sum(row[position] == name for row in orders),
                                     12 // len(variants))
            for a, b in itertools.combinations(variants, 2):
                self.assertEqual(sum(row.index(a) < row.index(b) for row in orders), 6)

    def test_exact_sample(self):
        line = "BenchmarkPolicyReads/Hot/Sync-2 100 8.6 ns/op 0 B/op 0 allocs/op"
        self.assertEqual(compare.sample(line, "PolicyReads/Hot/Sync", 2, 100)["ns/op"], 8.6)
        for output in (line + "\n" + line, line.replace("-2", ""),
                       line.replace(" 100 ", " 1 "), "no benchmarks ran"):
            with self.assertRaises(ValueError):
                compare.sample(output, "PolicyReads/Hot/Sync", 2, 100)

    def test_paired_summary(self):
        control = list(range(1, 13))
        ratios = [10, 4, 12, 8, 1, 7, 11, 6, 9, 2, 5, 3]
        other = [n * ratio for n, ratio in zip(control, ratios)]
        self.assertEqual(compare.summary(control, other), (6.5, 3, 10))
        with self.assertRaises(ValueError):
            compare.summary(control, other[:-1])

    def test_complete_plan(self):
        lines = []
        for block, cpu, name, n in compare.plan():
            suffix = "" if cpu == 1 else "-2"
            lines.append(f"{block + 1}\tBenchmark{name}{suffix} {n} 31 ns/op "
                         "0 B/op 0 allocs/op 2 peak-loads/op 0 drops/op "
                         "1 batches/op 200 hits/op 184 loads/op 384 requests/op")
        self.assertEqual(len(lines), 624)
        report = compare.report(lines)
        self.assertIn("1.00 [1.00, 1.00]", report)
        for incomplete in [lines[:-1], lines[1:], lines + lines[:1]]:
            with self.assertRaises(ValueError):
                compare.report(incomplete)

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

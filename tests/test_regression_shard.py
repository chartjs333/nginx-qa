import collections
import unittest

from tools.run_regression_shard import partition, test_ids


class RegressionShardTests(unittest.TestCase):
    def test_preserves_every_module_and_duplicate_test(self):
        class Example(unittest.TestCase):
            def runTest(self):
                pass

        modules = [unittest.TestSuite(Example() for _ in range(n)) for n in (1, 5, 3, 3)]
        whole = unittest.TestSuite(modules)
        shards = partition(whole, 3)
        self.assertEqual(collections.Counter(test_ids(whole)),
                         collections.Counter(i for part in shards for i in test_ids(part)))
        self.assertCountEqual([id(m) for m in modules],
                              [id(m) for part in shards for m in part])
        self.assertEqual([part.countTestCases() for part in shards], [5, 4, 3])
        self.assertEqual([part.countTestCases() for part in partition(whole, 1)], [12])

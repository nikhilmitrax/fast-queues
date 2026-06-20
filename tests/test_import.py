import unittest


class PackageImportTests(unittest.TestCase):
    def test_queue_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import Queue

        queue = Queue(capacity=2, slot_size=16)
        self.assertEqual(queue.capacity, 2)
        self.assertEqual(queue.slot_size, 16)
        queue.close()

    def test_fixed_queue_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import FixedQueue

        queue = FixedQueue(capacity=2, record_size=16)
        self.assertEqual(queue.capacity, 2)
        self.assertEqual(queue.record_size, 16)
        self.assertEqual(queue.slot_size, 16)
        queue.close()

    def test_spsc_queue_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import SpscQueue

        queue = SpscQueue(capacity=2, slot_size=16)
        self.assertEqual(queue.capacity, 2)
        self.assertEqual(queue.slot_size, 16)
        queue.close()

    def test_fixed_spsc_queue_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import FixedSpscQueue

        queue = FixedSpscQueue(capacity=2, record_size=16)
        self.assertEqual(queue.capacity, 2)
        self.assertEqual(queue.record_size, 16)
        self.assertEqual(queue.slot_size, 16)
        queue.close()

    def test_build_profile_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import build_profile

        self.assertIn(build_profile(), {"debug", "release"})


if __name__ == "__main__":
    unittest.main()

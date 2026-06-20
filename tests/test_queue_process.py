import multiprocessing as mp
import unittest

from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue


def _child_put(q: Queue, payload: bytes) -> None:
    q.put(payload)


def _child_get(q: Queue, out: mp.Queue) -> None:
    out.put(q.get())


def _child_get_claim_limit(q: Queue, out: mp.Queue) -> None:
    out.put(q.producer_claim_limit)


def _spsc_child_put(q: SpscQueue, payload: bytes) -> None:
    q.put(payload)


def _spsc_child_get(q: SpscQueue, out: mp.Queue) -> None:
    out.put(q.get())


def _fixed_child_put(q: FixedQueue, payload: bytes) -> None:
    q.put(payload)


def _fixed_child_get(q: FixedQueue, out: mp.Queue) -> None:
    out.put(q.get())


def _fixed_child_get_claim_limit(q: FixedQueue, out: mp.Queue) -> None:
    out.put(q.producer_claim_limit)


def _fixed_spsc_child_put(q: FixedSpscQueue, payload: bytes) -> None:
    q.put(payload)


def _fixed_spsc_child_get(q: FixedSpscQueue, out: mp.Queue) -> None:
    out.put(q.get())


class QueueProcessTests(unittest.TestCase):
    def test_spawned_child_can_put_into_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=4, slot_size=32)
        child = ctx.Process(target=_child_put, args=(q, b"from-child"))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(q.get(), b"from-child")
        q.close()

    def test_spawned_child_can_get_from_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=4, slot_size=32)
        result = ctx.Queue()
        q.put(b"from-parent")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), b"from-parent")
        q.close()

    def test_spawned_child_preserves_producer_claim_limit(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=4, slot_size=32, producer_claim_limit=3)
        result = ctx.Queue()
        child = ctx.Process(target=_child_get_claim_limit, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), 3)
        q.close()

    def test_spsc_spawned_child_can_put_into_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = SpscQueue(capacity=4, slot_size=32)
        child = ctx.Process(target=_spsc_child_put, args=(q, b"from-child"))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(q.get(), b"from-child")
        q.close()

    def test_spsc_spawned_child_can_get_from_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = SpscQueue(capacity=4, slot_size=32)
        result = ctx.Queue()
        q.put(b"from-parent")
        child = ctx.Process(target=_spsc_child_get, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), b"from-parent")
        q.close()

    def test_fixed_spawned_child_can_put_into_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = FixedQueue(capacity=4, record_size=16)
        child = ctx.Process(target=_fixed_child_put, args=(q, b"from-child-00000"))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(q.get(), b"from-child-00000")
        q.close()

    def test_fixed_spawned_child_can_get_from_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = FixedQueue(capacity=4, record_size=16)
        result = ctx.Queue()
        q.put(b"from-parent-0000")
        child = ctx.Process(target=_fixed_child_get, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), b"from-parent-0000")
        q.close()

    def test_fixed_spawned_child_preserves_producer_claim_limit(self) -> None:
        ctx = mp.get_context("spawn")
        q = FixedQueue(capacity=4, record_size=16, producer_claim_limit=2)
        result = ctx.Queue()
        child = ctx.Process(target=_fixed_child_get_claim_limit, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), 2)
        q.close()

    def test_fixed_spsc_spawned_child_can_put_into_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = FixedSpscQueue(capacity=4, record_size=16)
        child = ctx.Process(target=_fixed_spsc_child_put, args=(q, b"from-child-00000"))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(q.get(), b"from-child-00000")
        q.close()

    def test_fixed_spsc_spawned_child_can_get_from_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = FixedSpscQueue(capacity=4, record_size=16)
        result = ctx.Queue()
        q.put(b"from-parent-0000")
        child = ctx.Process(target=_fixed_spsc_child_get, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), b"from-parent-0000")
        q.close()


if __name__ == "__main__":
    unittest.main()

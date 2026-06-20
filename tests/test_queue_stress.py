import multiprocessing as mp
import queue as std_queue
import unittest

from fast_multiprocessing import FixedQueue, Queue


def _producer(q: Queue, producer_id: int, count: int) -> None:
    for index in range(count):
        q.put(f"{producer_id}:{index}".encode("ascii"))


def _fixed_payload(producer_id: int, index: int) -> bytes:
    return f"{producer_id:02d}:{index:05d}".encode("ascii")


def _fixed_producer(q: FixedQueue, producer_id: int, count: int) -> None:
    for index in range(count):
        q.put(_fixed_payload(producer_id, index))


def _consumer(q: Queue, total: int, out: mp.Queue) -> None:
    seen: list[bytes] = []
    for _ in range(total):
        seen.append(q.get(timeout=5.0))
    out.put(seen)


def _consumer_until_empty(q: Queue, out: mp.Queue) -> None:
    seen: list[bytes] = []
    while True:
        try:
            seen.append(q.get(timeout=0.05))
        except std_queue.Empty:
            out.put(seen)
            return


class QueueStressTests(unittest.TestCase):
    def test_many_producers_deliver_every_message_once(self) -> None:
        ctx = mp.get_context("spawn")
        producer_count = 4
        messages_per_producer = 128
        total = producer_count * messages_per_producer
        q = Queue(capacity=16, slot_size=32)
        out = ctx.Queue()
        consumer = ctx.Process(target=_consumer, args=(q, total, out))
        producers = [
            ctx.Process(target=_producer, args=(q, producer_id, messages_per_producer))
            for producer_id in range(producer_count)
        ]
        consumer.start()
        for process in producers:
            process.start()
        for process in producers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        consumer.join(10)
        self.assertEqual(consumer.exitcode, 0)
        seen = out.get(timeout=1)
        expected = {
            f"{producer_id}:{index}".encode("ascii")
            for producer_id in range(producer_count)
            for index in range(messages_per_producer)
        }
        self.assertEqual(set(seen), expected)
        self.assertEqual(len(seen), total)
        q.close()

    def test_fixed_queue_many_producers_deliver_every_record_once(self) -> None:
        ctx = mp.get_context("spawn")
        producer_count = 4
        messages_per_producer = 128
        total = producer_count * messages_per_producer
        q = FixedQueue(capacity=16, record_size=8)
        out = ctx.Queue()
        consumer = ctx.Process(target=_consumer, args=(q, total, out))
        producers = [
            ctx.Process(target=_fixed_producer, args=(q, producer_id, messages_per_producer))
            for producer_id in range(producer_count)
        ]
        consumer.start()
        for process in producers:
            process.start()
        for process in producers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        consumer.join(10)
        self.assertEqual(consumer.exitcode, 0)
        seen = out.get(timeout=1)
        expected = {
            _fixed_payload(producer_id, index)
            for producer_id in range(producer_count)
            for index in range(messages_per_producer)
        }
        self.assertEqual(set(seen), expected)
        self.assertEqual(len(seen), total)
        q.close()

    def test_many_consumers_partition_messages_without_duplicates(self) -> None:
        ctx = mp.get_context("spawn")
        total = 256
        q = Queue(capacity=total, slot_size=32)
        for index in range(total):
            q.put(f"msg:{index}".encode("ascii"))
        out = ctx.Queue()
        consumers = [ctx.Process(target=_consumer_until_empty, args=(q, out)) for _ in range(4)]
        for process in consumers:
            process.start()
        for process in consumers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        merged: list[bytes] = []
        for _ in consumers:
            merged.extend(out.get(timeout=1))
        self.assertEqual(len(merged), total)
        self.assertEqual(len(set(merged)), total)
        q.close()

    def test_fixed_queue_many_consumers_partition_records_without_duplicates(self) -> None:
        ctx = mp.get_context("spawn")
        total = 256
        q = FixedQueue(capacity=total, record_size=8)
        for index in range(total):
            q.put(_fixed_payload(0, index))
        out = ctx.Queue()
        consumers = [ctx.Process(target=_consumer_until_empty, args=(q, out)) for _ in range(4)]
        for process in consumers:
            process.start()
        for process in consumers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        merged: list[bytes] = []
        for _ in consumers:
            merged.extend(out.get(timeout=1))
        self.assertEqual(len(merged), total)
        self.assertEqual(len(set(merged)), total)
        q.close()


if __name__ == "__main__":
    unittest.main()

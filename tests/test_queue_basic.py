import array
import queue as std_queue
import unittest

from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue


class QueueBasicTests(unittest.TestCase):
    def test_producer_claim_limit_is_optional_and_validated(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        self.assertIsNone(q.producer_claim_limit)
        q.close()

        q = Queue(capacity=2, slot_size=16, producer_claim_limit=3)
        self.assertEqual(q.producer_claim_limit, 3)
        q.close()

        with self.assertRaisesRegex(ValueError, "producer_claim_limit must be greater than 0"):
            Queue(capacity=2, slot_size=16, producer_claim_limit=0)

    def test_put_get_bytes_round_trips(self) -> None:
        q = Queue(capacity=4, slot_size=32)
        q.put(b"abc")
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_put_many_get_many_round_trips_in_fifo_order(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many([b"a", b"bb", b"ccc"]), 3)
        self.assertEqual(q.get_many(2), [b"a", b"bb"])
        self.assertEqual(q.get_many(2), [b"ccc"])
        q.close()

    def test_put_many_repeated_list_round_trips_in_fifo_order(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many([payload] * 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_prefix_then_mixed_round_trips(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many([payload, payload, b"zz"]), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"zz"])
        q.close()

    def test_put_many_repeated_tuple_round_trips_in_fifo_order(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many((payload, payload, payload)), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_round_trips_in_fifo_order(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_repeated(b"xy", 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_get_many_into_copies_messages_into_fixed_slots(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb", b"ccc"])
        buffer = bytearray(8)
        lengths = q.get_many_into(buffer, 2)
        self.assertEqual(lengths, [1, 2])
        self.assertEqual(buffer[:4], b"a\x00\x00\x00")
        self.assertEqual(buffer[4:8], b"bb\x00\x00")
        lengths = q.get_many_into(buffer, 2)
        self.assertEqual(lengths, [3])
        self.assertEqual(buffer[:4], b"ccc\x00")
        q.close()

    def test_get_many_into_lengths_writes_lengths_into_reusable_buffer(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb", b"ccc"])
        buffer = bytearray(8)
        lengths = array.array("Q", [999, 999])
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 2)
        self.assertEqual(lengths.tolist(), [1, 2])
        self.assertEqual(buffer[:4], b"a\x00\x00\x00")
        self.assertEqual(buffer[4:8], b"bb\x00\x00")
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 1)
        self.assertEqual(lengths.tolist(), [3, 2])
        self.assertEqual(buffer[:4], b"ccc\x00")
        q.close()

    def test_get_many_into_lengths_rejects_small_lengths_buffer_without_consuming(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put(b"abc")
        with self.assertRaisesRegex(
            ValueError,
            "lengths buffer length 8 is smaller than required 16",
        ):
            q.get_many_into_lengths(bytearray(8), array.array("Q", [0]), 2)
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_many_into_lengths_accepts_offset_uint64_memoryview(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb"])
        buffer = bytearray(8)
        raw_lengths = bytearray(17)
        lengths = memoryview(raw_lengths)[1:17].cast("Q")
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 2)
        self.assertEqual(lengths.tolist(), [1, 2])
        q.close()

    def test_get_many_into_count_returns_only_message_count(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put_many([b"aaaa", b"bbbb", b"cccc"])
        buffer = bytearray(8)
        count = q.get_many_into_count(buffer, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer[:4], b"aaaa")
        self.assertEqual(buffer[4:8], b"bbbb")
        count = q.get_many_into_count(buffer, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:4], b"cccc")
        q.close()

    def test_get_many_into_packed_count_copies_messages_contiguously(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put_many([b"aa", b"bb", b"cc"])
        buffer = bytearray(4)
        count = q.get_many_into_packed_count(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_into_packed_count(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_into_packed_count_rejects_too_small_stride_without_consuming(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "payload length 3 exceeds packed payload_size 2"):
            q.get_many_into_packed_count(bytearray(2), 2, 1)
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_many_fixed_into_count_unchecked_copies_fixed_records(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_fixed_into_lengths_unchecked_writes_fixed_lengths(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_many_fixed_into_count_unchecked_rejects_invalid_inputs(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many_fixed_into_count_unchecked(bytearray(), 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 9 exceeds slot_size 8"):
            q.get_many_fixed_into_count_unchecked(bytearray(9), 9, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.get_many_fixed_into_count_unchecked(bytearray(3), 2, 2)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(), array.array("Q", [0]), 2, 0
            )
        with self.assertRaisesRegex(ValueError, "payload length 9 exceeds slot_size 8"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(9), array.array("Q", [0]), 9, 1
            )
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(3), array.array("Q", [0, 0]), 2, 2
            )
        with self.assertRaisesRegex(
            ValueError,
            "lengths buffer length 8 is smaller than required 16",
        ):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(4), array.array("Q", [0]), 2, 2
            )
        q.close()

    def test_get_many_into_rejects_small_buffer_without_consuming_message(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "buffer length 7 is smaller than required 8"):
            q.get_many_into(bytearray(7), 2)
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_many_rejects_zero_max_messages(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many(0)
        q.close()

    def test_put_many_rejects_oversized_payload_without_writing(self) -> None:
        q = Queue(capacity=4, slot_size=3)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put_many([b"ok", b"tool"])
        with self.assertRaisesRegex(ValueError, "count must be greater than 0"):
            q.put_many_repeated(b"ok", 0)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put_many_repeated(b"tool", 1)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.close()

    def test_put_many_from_packed_buffer_round_trips_fixed_size_messages(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(bytearray(b"aabbcc"), 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        self.assertEqual(q.put_many_from(b"ddeeff", 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"dd", b"ee", b"ff"])
        q.close()

    def test_put_many_from_bytes_round_trips_fixed_size_messages(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from_bytes(b"aabbcc", 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        q.close()

    def test_put_many_from_rejects_invalid_inputs_without_writing(self) -> None:
        q = Queue(capacity=4, slot_size=4)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from(bytearray(b"abcd"), 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many_from(bytearray(b"abcde"), 5, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from(bytearray(b"abc"), 2, 2)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from_bytes(b"abcd", 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many_from_bytes(b"abcde", 5, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from_bytes(b"abc", 2, 2)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.close()

    def test_put_from_accepts_reusable_bytearray(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        payload = bytearray(b"abc")
        q.put_from(payload)
        payload[:] = b"xyz"
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_put_from_accepts_memoryview(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        payload = bytearray(b"abc")
        q.put_from(memoryview(payload))
        payload[:] = b"xyz"
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_put_from_rejects_payload_larger_than_slot_size(self) -> None:
        q = Queue(capacity=2, slot_size=3)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put_from(bytearray(b"abcd"))
        q.close()

    def test_get_into_copies_payload_into_reusable_bytearray(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        buffer = bytearray(8)
        length = q.get_into(buffer)
        self.assertEqual(length, 3)
        self.assertEqual(buffer[:length], b"abc")
        q.close()

    def test_get_into_accepts_writable_memoryview(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        storage = bytearray(8)
        length = q.get_into(memoryview(storage))
        self.assertEqual(length, 3)
        self.assertEqual(storage[:length], b"abc")
        q.close()

    def test_get_into_rejects_readonly_buffer_without_consuming_message(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "buffer must be writable"):
            q.get_into(memoryview(bytes(8)))
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_into_rejects_non_contiguous_buffer_without_consuming_message(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "buffer must be C-contiguous"):
            q.get_into(memoryview(bytearray(16))[::2])
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_into_works_with_capacity_one_queue(self) -> None:
        q = Queue(capacity=1, slot_size=8)
        q.put(b"abc")
        buffer = bytearray(8)
        length = q.get_into(buffer)
        self.assertEqual(length, 3)
        self.assertEqual(buffer[:length], b"abc")
        q.close()

    def test_get_into_rejects_small_buffer_without_consuming_message(self) -> None:
        q = Queue(capacity=4, slot_size=8)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "buffer length 2 is smaller than slot_size 8"):
            q.get_into(bytearray(2))
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_rejects_payload_larger_than_slot_size(self) -> None:
        q = Queue(capacity=2, slot_size=3)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put(b"abcd")
        q.close()

    def test_nonblocking_get_from_empty_queue_raises_empty(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.close()

    def test_nonblocking_put_to_full_queue_raises_full(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.put(b"one")
        with self.assertRaises(std_queue.Full):
            q.put(b"two", block=False)
        q.close()

    def test_close_prevents_operations(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.close()
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.put(b"x")
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.get(block=False)

    def test_size_state_helpers_reflect_ring_state(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        self.assertTrue(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 0)
        q.put(b"a")
        self.assertFalse(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 1)
        q.put(b"b")
        self.assertTrue(q.full())
        self.assertEqual(q.qsize(), 2)
        self.assertEqual(q.get(), b"a")
        self.assertEqual(q.get(), b"b")
        self.assertTrue(q.empty())
        q.close()

    def test_ring_wraparound_preserves_fifo_order(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        q.put(b"a")
        q.put(b"b")
        self.assertEqual(q.get(), b"a")
        q.put(b"c")
        self.assertEqual(q.get(), b"b")
        self.assertEqual(q.get(), b"c")
        q.close()

    def test_get_timeout_raises_empty_after_waiting(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        with self.assertRaises(std_queue.Empty):
            q.get(timeout=0.01)
        q.close()

    def test_put_timeout_raises_full_after_waiting(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.put(b"x")
        with self.assertRaises(std_queue.Full):
            q.put(b"y", timeout=0.01)
        q.close()

    def test_timeout_with_nonblocking_mode_is_rejected(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        with self.assertRaisesRegex(ValueError, "timeout is invalid when block is false"):
            q.get(block=False, timeout=0.01)
        with self.assertRaisesRegex(ValueError, "timeout is invalid when block is false"):
            q.put(b"x", block=False, timeout=0.01)
        q.close()


class SpscQueueBasicTests(unittest.TestCase):
    def test_put_get_bytes_round_trips_in_fifo_order(self) -> None:
        q = SpscQueue(capacity=2, slot_size=16)
        q.put(b"a")
        q.put(b"bb")
        self.assertEqual(q.get(), b"a")
        q.put(b"ccc")
        self.assertEqual(q.get(), b"bb")
        self.assertEqual(q.get(), b"ccc")
        q.close()

    def test_put_many_get_many_round_trips_in_fifo_order(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many([b"a", b"bb", b"ccc"]), 3)
        self.assertEqual(q.get_many(2), [b"a", b"bb"])
        self.assertEqual(q.get_many(2), [b"ccc"])
        q.close()

    def test_put_many_repeated_list_round_trips_in_fifo_order(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many([payload] * 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_prefix_then_mixed_round_trips(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many([payload, payload, b"zz"]), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"zz"])
        q.close()

    def test_put_many_repeated_tuple_round_trips_in_fifo_order(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        payload = b"xy"
        self.assertEqual(q.put_many((payload, payload, payload)), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_round_trips_in_fifo_order(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_repeated(b"xy", 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_from_round_trips_reusable_buffer(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        payload = bytearray(b"abcd")
        q.put_from(payload)
        payload[:] = b"wxyz"
        self.assertEqual(q.get(), b"abcd")
        q.close()

    def test_put_many_from_packed_buffer_round_trips_fixed_size_messages(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(bytearray(b"aabbcc"), 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        self.assertEqual(q.put_many_from(b"ddeeff", 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"dd", b"ee", b"ff"])
        q.close()

    def test_put_many_from_bytes_round_trips_fixed_size_messages(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from_bytes(b"aabbcc", 2, 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        q.close()

    def test_put_many_from_rejects_invalid_inputs_without_writing(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from(bytearray(b"abcd"), 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many_from(bytearray(b"abcde"), 5, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from(bytearray(b"abc"), 2, 2)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from_bytes(b"abcd", 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many_from_bytes(b"abcde", 5, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from_bytes(b"abc", 2, 2)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.close()

    def test_get_many_into_copies_messages_into_fixed_slots(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb", b"ccc"])
        buffer = bytearray(8)
        lengths = q.get_many_into(buffer, 2)
        self.assertEqual(lengths, [1, 2])
        self.assertEqual(buffer[:4], b"a\x00\x00\x00")
        self.assertEqual(buffer[4:8], b"bb\x00\x00")
        lengths = q.get_many_into(buffer, 2)
        self.assertEqual(lengths, [3])
        self.assertEqual(buffer[:4], b"ccc\x00")
        q.close()

    def test_get_many_into_lengths_writes_lengths_into_reusable_buffer(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb", b"ccc"])
        buffer = bytearray(8)
        lengths = array.array("Q", [999, 999])
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 2)
        self.assertEqual(lengths.tolist(), [1, 2])
        self.assertEqual(buffer[:4], b"a\x00\x00\x00")
        self.assertEqual(buffer[4:8], b"bb\x00\x00")
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 1)
        self.assertEqual(lengths.tolist(), [3, 2])
        self.assertEqual(buffer[:4], b"ccc\x00")
        q.close()

    def test_get_many_into_lengths_accepts_offset_uint64_memoryview(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        q.put_many([b"a", b"bb"])
        buffer = bytearray(8)
        raw_lengths = bytearray(17)
        lengths = memoryview(raw_lengths)[1:17].cast("Q")
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 2)
        self.assertEqual(lengths.tolist(), [1, 2])
        q.close()

    def test_get_many_into_count_returns_only_message_count(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        q.put_many([b"aaaa", b"bbbb", b"cccc"])
        buffer = bytearray(8)
        count = q.get_many_into_count(buffer, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer[:4], b"aaaa")
        self.assertEqual(buffer[4:8], b"bbbb")
        count = q.get_many_into_count(buffer, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:4], b"cccc")
        q.close()

    def test_get_into_copies_payload_into_reusable_bytearray(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        q.put(b"abc")
        buffer = bytearray(8)
        length = q.get_into(buffer)
        self.assertEqual(length, 3)
        self.assertEqual(buffer[:length], b"abc")
        q.close()

    def test_get_many_into_packed_count_copies_messages_contiguously(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        q.put_many([b"aa", b"bb", b"cc"])
        buffer = bytearray(4)
        count = q.get_many_into_packed_count(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_into_packed_count(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_into_packed_count_rejects_too_small_stride_without_consuming(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "payload length 3 exceeds packed payload_size 2"):
            q.get_many_into_packed_count(bytearray(2), 2, 1)
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_get_many_fixed_into_count_unchecked_copies_fixed_records(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_fixed_into_lengths_unchecked_writes_fixed_lengths(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_many_fixed_into_count_unchecked_rejects_invalid_inputs(self) -> None:
        q = SpscQueue(capacity=4, slot_size=8)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many_fixed_into_count_unchecked(bytearray(), 2, 0)
        with self.assertRaisesRegex(ValueError, "payload length 9 exceeds slot_size 8"):
            q.get_many_fixed_into_count_unchecked(bytearray(9), 9, 1)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.get_many_fixed_into_count_unchecked(bytearray(3), 2, 2)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(), array.array("Q", [0]), 2, 0
            )
        with self.assertRaisesRegex(ValueError, "payload length 9 exceeds slot_size 8"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(9), array.array("Q", [0]), 9, 1
            )
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(3), array.array("Q", [0, 0]), 2, 2
            )
        with self.assertRaisesRegex(
            ValueError,
            "lengths buffer length 8 is smaller than required 16",
        ):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(4), array.array("Q", [0]), 2, 2
            )
        q.close()

    def test_batch_operations_reject_invalid_inputs_without_consuming(self) -> None:
        q = SpscQueue(capacity=4, slot_size=4)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.get_many(0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many([b"ok", b"tools"])
        with self.assertRaisesRegex(ValueError, "count must be greater than 0"):
            q.put_many_repeated(b"ok", 0)
        with self.assertRaisesRegex(ValueError, "payload length 5 exceeds slot_size 4"):
            q.put_many_repeated(b"tools", 1)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "buffer length 7 is smaller than required 8"):
            q.get_many_into(bytearray(7), 2)
        self.assertEqual(q.get(), b"abc")
        q.put(b"abc")
        with self.assertRaisesRegex(
            ValueError,
            "lengths buffer length 8 is smaller than required 16",
        ):
            q.get_many_into_lengths(bytearray(8), array.array("Q", [0]), 2)
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_rejects_payload_larger_than_slot_size(self) -> None:
        q = SpscQueue(capacity=2, slot_size=3)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put(b"tool")
        q.close()

    def test_nonblocking_empty_and_full_match_queue_exceptions(self) -> None:
        q = SpscQueue(capacity=1, slot_size=16)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.put(b"one")
        with self.assertRaises(std_queue.Full):
            q.put(b"two", block=False)
        self.assertEqual(q.get(), b"one")
        q.close()

    def test_size_state_helpers_reflect_ring_state(self) -> None:
        q = SpscQueue(capacity=2, slot_size=16)
        self.assertTrue(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 0)
        q.put(b"a")
        self.assertFalse(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 1)
        q.put(b"b")
        self.assertTrue(q.full())
        self.assertEqual(q.qsize(), 2)
        self.assertEqual(q.get(), b"a")
        self.assertEqual(q.get(), b"b")
        self.assertTrue(q.empty())
        q.close()

    def test_close_prevents_operations(self) -> None:
        q = SpscQueue(capacity=1, slot_size=16)
        q.close()
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.put(b"x")
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.get(block=False)


class FixedQueueBasicTests(unittest.TestCase):
    def test_producer_claim_limit_is_optional_and_validated(self) -> None:
        q = FixedQueue(capacity=2, record_size=4)
        self.assertIsNone(q.producer_claim_limit)
        q.close()

        q = FixedQueue(capacity=2, record_size=4, producer_claim_limit=2)
        self.assertEqual(q.producer_claim_limit, 2)
        q.close()

        with self.assertRaisesRegex(ValueError, "producer_claim_limit must be greater than 0"):
            FixedQueue(capacity=2, record_size=4, producer_claim_limit=0)

    def test_put_get_fixed_records_round_trip(self) -> None:
        q = FixedQueue(capacity=2, record_size=4)
        q.put(b"aaaa")
        q.put(b"bbbb")
        self.assertEqual(q.get(), b"aaaa")
        q.put(b"cccc")
        self.assertEqual(q.get(), b"bbbb")
        self.assertEqual(q.get(), b"cccc")
        q.close()

    def test_put_many_get_many_fixed_records_round_trip(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many([b"aa", b"bb", b"cc"]), 3)
        self.assertEqual(q.get_many(2), [b"aa", b"bb"])
        self.assertEqual(q.get_many(2), [b"cc"])
        q.close()

    def test_put_many_repeated_fixed_record_round_trips(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        payload = b"xy"
        self.assertEqual(q.put_many([payload] * 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_api_round_trips_fixed_records(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_repeated(b"xy", 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_from_round_trips_reusable_fixed_record_buffer(self) -> None:
        q = FixedQueue(capacity=4, record_size=4)
        payload = bytearray(b"abcd")
        q.put_from(payload)
        payload[:] = b"wxyz"
        self.assertEqual(q.get(), b"abcd")
        q.close()

    def test_put_many_repeated_fixed_prefix_then_mixed_round_trips(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        payload = b"xy"
        self.assertEqual(q.put_many([payload, payload, b"zz"]), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"zz"])
        q.close()

    def test_put_many_from_and_fixed_get_copy_packed_records(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_into_lengths_writes_fixed_lengths(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        q.put_many([b"aa", b"bb", b"cc"])
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])

        count = q.get_many_into_lengths(buffer, lengths, 2)

        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_many_fixed_into_lengths_unchecked_writes_fixed_lengths(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        q.put_many_from_bytes(b"aabbcc", 3)
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])

        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)

        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_into_copies_fixed_record_into_reusable_bytearray(self) -> None:
        q = FixedQueue(capacity=4, record_size=4)
        q.put(b"abcd")
        buffer = bytearray(4)
        length = q.get_into(buffer)
        self.assertEqual(length, 4)
        self.assertEqual(buffer, b"abcd")
        q.close()

    def test_put_many_from_bytes_round_trips_fixed_records(self) -> None:
        q = FixedQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_from_bytes(b"aabbcc", 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        q.close()

    def test_rejects_variable_length_records_without_consuming(self) -> None:
        q = FixedQueue(capacity=4, record_size=4)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_from(bytearray(b"abc"))
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_many_from(b"abc", 3, 1)
        with self.assertRaisesRegex(ValueError, "count must be greater than 0"):
            q.put_many_repeated(b"wxyz", 0)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_many_repeated(b"abc", 1)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from_bytes(b"", 0)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from_bytes(b"abc", 1)
        q.put(b"wxyz")
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.get_many_fixed_into_count_unchecked(bytearray(3), 3, 1)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(3),
                array.array("Q", [0]),
                3,
                1,
            )
        self.assertEqual(q.get(), b"wxyz")
        q.close()

    def test_nonblocking_empty_and_full_match_queue_exceptions(self) -> None:
        q = FixedQueue(capacity=1, record_size=4)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.put(b"aaaa")
        with self.assertRaises(std_queue.Full):
            q.put(b"bbbb", block=False)
        self.assertEqual(q.get(), b"aaaa")
        q.put(b"cccc")
        self.assertEqual(q.get_many(2), [b"cccc"])
        q.close()

    def test_size_state_helpers_reflect_ring_state(self) -> None:
        q = FixedQueue(capacity=2, record_size=4)
        self.assertTrue(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 0)
        q.put(b"aaaa")
        self.assertFalse(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 1)
        q.put(b"bbbb")
        self.assertTrue(q.full())
        self.assertEqual(q.qsize(), 2)
        q.close()
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.get(block=False)


class FixedSpscQueueBasicTests(unittest.TestCase):
    def test_put_get_fixed_records_round_trip(self) -> None:
        q = FixedSpscQueue(capacity=2, record_size=4)
        q.put(b"aaaa")
        q.put(b"bbbb")
        self.assertEqual(q.get(), b"aaaa")
        q.put(b"cccc")
        self.assertEqual(q.get(), b"bbbb")
        self.assertEqual(q.get(), b"cccc")
        q.close()

    def test_put_many_get_many_fixed_records_round_trip(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many([b"aa", b"bb", b"cc"]), 3)
        self.assertEqual(q.get_many(2), [b"aa", b"bb"])
        self.assertEqual(q.get_many(2), [b"cc"])
        q.close()

    def test_put_many_repeated_fixed_record_round_trips(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        payload = b"xy"
        self.assertEqual(q.put_many([payload] * 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_many_repeated_api_round_trips_fixed_records(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_repeated(b"xy", 3), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"xy"])
        q.close()

    def test_put_from_round_trips_reusable_fixed_record_buffer(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=4)
        payload = bytearray(b"abcd")
        q.put_from(payload)
        payload[:] = b"wxyz"
        self.assertEqual(q.get(), b"abcd")
        q.close()

    def test_put_many_repeated_fixed_prefix_then_mixed_round_trips(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        payload = b"xy"
        self.assertEqual(q.put_many([payload, payload, b"zz"]), 3)
        self.assertEqual(q.get_many(3), [b"xy", b"xy", b"zz"])
        q.close()

    def test_put_many_from_and_fixed_get_copy_packed_records(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_from(b"aabbcc", 2, 3), 3)
        buffer = bytearray(4)
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        count = q.get_many_fixed_into_count_unchecked(buffer, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        q.close()

    def test_get_many_into_lengths_writes_fixed_lengths(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        q.put_many([b"aa", b"bb", b"cc"])
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])

        count = q.get_many_into_lengths(buffer, lengths, 2)

        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_into_lengths(buffer, lengths, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_many_fixed_into_lengths_unchecked_writes_fixed_lengths(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        q.put_many_from_bytes(b"aabbcc", 3)
        buffer = bytearray(4)
        lengths = array.array("Q", [0, 0])

        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)

        self.assertEqual(count, 2)
        self.assertEqual(buffer, b"aabb")
        self.assertEqual(lengths.tolist(), [2, 2])
        count = q.get_many_fixed_into_lengths_unchecked(buffer, lengths, 2, 2)
        self.assertEqual(count, 1)
        self.assertEqual(buffer[:2], b"cc")
        self.assertEqual(lengths.tolist(), [2, 2])
        q.close()

    def test_get_into_copies_fixed_record_into_reusable_bytearray(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=4)
        q.put(b"abcd")
        buffer = bytearray(4)
        length = q.get_into(buffer)
        self.assertEqual(length, 4)
        self.assertEqual(buffer, b"abcd")
        q.close()

    def test_put_many_from_bytes_round_trips_fixed_records(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=2)
        self.assertEqual(q.put_many_from_bytes(b"aabbcc", 3), 3)
        self.assertEqual(q.get_many(3), [b"aa", b"bb", b"cc"])
        q.close()

    def test_rejects_variable_length_records_without_consuming(self) -> None:
        q = FixedSpscQueue(capacity=4, record_size=4)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put(b"abc")
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_from(bytearray(b"abc"))
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_many_from(b"abc", 3, 1)
        with self.assertRaisesRegex(ValueError, "count must be greater than 0"):
            q.put_many_repeated(b"wxyz", 0)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.put_many_repeated(b"abc", 1)
        with self.assertRaisesRegex(ValueError, "max_messages must be greater than 0"):
            q.put_many_from_bytes(b"", 0)
        with self.assertRaisesRegex(ValueError, "buffer length 3 is smaller than required 4"):
            q.put_many_from_bytes(b"abc", 1)
        q.put(b"wxyz")
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.get_many_fixed_into_count_unchecked(bytearray(3), 3, 1)
        with self.assertRaisesRegex(ValueError, "payload length 3 must equal record_size 4"):
            q.get_many_fixed_into_lengths_unchecked(
                bytearray(3),
                array.array("Q", [0]),
                3,
                1,
            )
        self.assertEqual(q.get(), b"wxyz")
        q.close()

    def test_nonblocking_empty_and_full_match_queue_exceptions(self) -> None:
        q = FixedSpscQueue(capacity=1, record_size=4)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.put(b"aaaa")
        with self.assertRaises(std_queue.Full):
            q.put(b"bbbb", block=False)
        self.assertEqual(q.get(), b"aaaa")
        q.close()

    def test_size_state_helpers_reflect_ring_state(self) -> None:
        q = FixedSpscQueue(capacity=2, record_size=4)
        self.assertTrue(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 0)
        q.put(b"aaaa")
        self.assertFalse(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 1)
        q.put(b"bbbb")
        self.assertTrue(q.full())
        self.assertEqual(q.qsize(), 2)
        q.close()
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.get(block=False)


if __name__ == "__main__":
    unittest.main()

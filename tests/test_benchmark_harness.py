import contextlib
import io
import json
import subprocess
import sys
import time
import unittest

import benchmarks.bench_batch as batch_bench
import benchmarks.bench_fixed_spsc_sweep as fixed_spsc_sweep_bench
import benchmarks.bench_queues as bench
import benchmarks.bench_put_from as put_from_bench


class BenchmarkHarnessTests(unittest.TestCase):
    def _run_batch_mode_with_fake_processes(
        self,
        mode: str,
        queue_name: str = "fast_multiprocessing.SpscQueue",
    ):
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            slot_size = 4

            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            return fake_queue

        original_get_context = batch_bench.mp.get_context
        original_wait_for_ready = batch_bench._wait_for_ready
        original_perf_counter = batch_bench.time.perf_counter
        original_build_profile = batch_bench.fast_build_profile
        try:
            batch_bench.mp.get_context = fake_get_context
            batch_bench._wait_for_ready = fake_wait_for_ready
            batch_bench.time.perf_counter = lambda: next(perf_counter_values)
            batch_bench.fast_build_profile = lambda: "release"

            record = batch_bench._bench_mode(
                queue_name,
                queue_factory,
                mode,
                "spsc",
                8,
                4,
                2,
                4,
                4,
                None,
            )
        finally:
            batch_bench.mp.get_context = original_get_context
            batch_bench._wait_for_ready = original_wait_for_ready
            batch_bench.time.perf_counter = original_perf_counter
            batch_bench.fast_build_profile = original_build_profile

        return record, FakeProcess.created, ready_counts, fake_context, fake_queue

    def test_worker_functions_wait_for_start_event_before_queue_access(self) -> None:
        class Gate:
            def __init__(self) -> None:
                self.waits = 0

            def wait(self) -> None:
                self.waits += 1

        class QueueProbe:
            def __init__(self, gate: Gate, value: bytes = b"x") -> None:
                self.gate = gate
                self.value = value
                self.operations: list[str] = []

            def put(self, _payload: bytes) -> None:
                if self.gate.waits == 0:
                    raise AssertionError("put happened before start event")
                self.operations.append("put")

            def get(self) -> bytes:
                if self.gate.waits == 0:
                    raise AssertionError("get happened before start event")
                self.operations.append("get")
                return self.value

        producer_gate = Gate()
        producer_queue = QueueProbe(producer_gate)
        bench._producer(producer_queue, b"x", 2, producer_gate)
        self.assertEqual(producer_gate.waits, 1)
        self.assertEqual(producer_queue.operations, ["put", "put"])

        consumer_gate = Gate()
        consumer_queue = QueueProbe(consumer_gate)
        bench._consumer(consumer_queue, 2, consumer_gate)
        self.assertEqual(consumer_gate.waits, 1)
        self.assertEqual(consumer_queue.operations, ["get", "get"])

        latency_producer_gate = Gate()
        latency_producer_queue = QueueProbe(latency_producer_gate)
        bench._latency_producer(latency_producer_queue, 8, 1, latency_producer_gate)
        self.assertEqual(latency_producer_gate.waits, 1)
        self.assertEqual(latency_producer_queue.operations, ["put"])

        timestamp = time.perf_counter_ns().to_bytes(8, "little")
        latency_consumer_gate = Gate()
        latency_consumer_queue = QueueProbe(latency_consumer_gate, timestamp)
        latency_out = QueueProbe(latency_consumer_gate)
        bench._latency_consumer(
            latency_consumer_queue,
            1,
            latency_out,
            latency_consumer_gate,
        )
        self.assertEqual(latency_consumer_gate.waits, 1)
        self.assertEqual(latency_consumer_queue.operations, ["get"])
        self.assertEqual(latency_out.operations, ["put"])

        roundtrip_gate = Gate()
        request_queue = QueueProbe(roundtrip_gate, b"request")
        response_queue = QueueProbe(roundtrip_gate)
        bench._roundtrip_echo(request_queue, response_queue, 1, roundtrip_gate)
        self.assertEqual(roundtrip_gate.waits, 1)
        self.assertEqual(request_queue.operations, ["get"])
        self.assertEqual(response_queue.operations, ["put"])

    def test_batch_producer_reuses_full_batch_list(self) -> None:
        class Gate:
            def __init__(self) -> None:
                self.waits = 0

            def wait(self) -> None:
                self.waits += 1

        class QueueProbe:
            def __init__(self) -> None:
                self.batches: list[list[bytes]] = []

            def put_many(self, batch: list[bytes]) -> None:
                self.batches.append(batch)

        gate = Gate()
        queue = QueueProbe()

        batch_bench._batch_producer(queue, b"xx", 10, 4, gate)

        self.assertEqual(gate.waits, 1)
        self.assertEqual([len(batch) for batch in queue.batches], [4, 4, 2])
        self.assertIs(queue.batches[0], queue.batches[1])
        self.assertIsNot(queue.batches[0], queue.batches[2])
        self.assertEqual(queue.batches[2], [b"xx", b"xx"])

    def test_put_from_benchmark_batch_producers_use_packed_buffers(self) -> None:
        class Gate:
            def __init__(self) -> None:
                self.waits = 0

            def wait(self) -> None:
                self.waits += 1

        class QueueProbe:
            def __init__(self) -> None:
                self.from_calls: list[tuple[int, int, int]] = []
                self.from_bytes_calls: list[tuple[int, int, int]] = []
                self.fixed_from_bytes_calls: list[tuple[int, int]] = []
                self.repeated_calls: list[tuple[int, int]] = []

            def put_many_from(self, buffer, payload_size: int, max_messages: int) -> None:
                self.from_calls.append((len(buffer), payload_size, max_messages))

            def put_many_from_bytes(self, data, *args) -> None:
                if len(args) == 2:
                    payload_size, max_messages = args
                    self.from_bytes_calls.append((len(data), payload_size, max_messages))
                elif len(args) == 1:
                    (max_messages,) = args
                    self.fixed_from_bytes_calls.append((len(data), max_messages))
                else:
                    raise AssertionError("unexpected put_many_from_bytes call")

            def put_many_repeated(self, payload, count: int) -> None:
                self.repeated_calls.append((len(payload), count))

        gate = Gate()
        queue = QueueProbe()

        put_from_bench._put_many_from_producer(queue, 2, 5, 3, gate)
        put_from_bench._put_many_from_bytes_producer(queue, 2, 5, 3, gate)
        put_from_bench._put_many_from_bytes_fixed_producer(queue, 2, 5, 3, gate)
        put_from_bench._put_many_repeated_producer(queue, 2, 5, 3, gate)

        self.assertEqual(gate.waits, 4)
        self.assertEqual(queue.from_calls, [(6, 2, 3), (6, 2, 2)])
        self.assertEqual(queue.from_bytes_calls, [(6, 2, 3), (6, 2, 2)])
        self.assertEqual(queue.fixed_from_bytes_calls, [(6, 3), (6, 2)])
        self.assertEqual(queue.repeated_calls, [(2, 3), (2, 2)])

    def test_put_from_benchmark_batch_modes_are_wired_without_live_queue(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            def __init__(self, capacity: int, slot_size: int) -> None:
                self.capacity = capacity
                self.slot_size = slot_size
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        original_get_context = put_from_bench.mp.get_context
        original_wait_for_ready = put_from_bench._wait_for_ready
        original_queue = put_from_bench.Queue
        original_perf_counter = put_from_bench.time.perf_counter
        original_build_profile = put_from_bench.fast_build_profile
        try:
            put_from_bench.mp.get_context = fake_get_context
            put_from_bench._wait_for_ready = fake_wait_for_ready
            put_from_bench.Queue = FakeQueue
            put_from_bench.time.perf_counter = lambda: next(perf_counter_values)
            put_from_bench.fast_build_profile = lambda: "release"

            record = put_from_bench._bench_mode(
                "fast_multiprocessing.Queue",
                lambda capacity, slot_size, payload_size: put_from_bench.Queue(
                    capacity,
                    slot_size,
                ),
                "put_many_from_bytes",
                8,
                4,
                16,
                4,
                2,
            )
        finally:
            put_from_bench.mp.get_context = original_get_context
            put_from_bench._wait_for_ready = original_wait_for_ready
            put_from_bench.Queue = original_queue
            put_from_bench.time.perf_counter = original_perf_counter
            put_from_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.send_mode, "put_many_from_bytes")
        self.assertEqual(record.batch_size, 2)
        self.assertEqual(record.messages_per_second, 4.0)
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, put_from_bench._put_many_from_bytes_producer)
        self.assertIs(FakeProcess.created[1].target, bench._consumer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(FakeProcess.created[0].args[0].was_closed)

    def test_put_from_benchmark_put_many_repeated_mode_is_wired_without_live_queue(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            def __init__(self, capacity: int, slot_size: int) -> None:
                self.capacity = capacity
                self.slot_size = slot_size
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        ready_counts: list[int] = []
        perf_counter_values = iter([20.0, 21.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        original_get_context = put_from_bench.mp.get_context
        original_wait_for_ready = put_from_bench._wait_for_ready
        original_queue = put_from_bench.Queue
        original_perf_counter = put_from_bench.time.perf_counter
        original_build_profile = put_from_bench.fast_build_profile
        try:
            put_from_bench.mp.get_context = fake_get_context
            put_from_bench._wait_for_ready = fake_wait_for_ready
            put_from_bench.Queue = FakeQueue
            put_from_bench.time.perf_counter = lambda: next(perf_counter_values)
            put_from_bench.fast_build_profile = lambda: "release"

            record = put_from_bench._bench_mode(
                "fast_multiprocessing.Queue",
                lambda capacity, slot_size, payload_size: put_from_bench.Queue(
                    capacity,
                    slot_size,
                ),
                "put_many_repeated",
                8,
                4,
                16,
                4,
                2,
            )
        finally:
            put_from_bench.mp.get_context = original_get_context
            put_from_bench._wait_for_ready = original_wait_for_ready
            put_from_bench.Queue = original_queue
            put_from_bench.time.perf_counter = original_perf_counter
            put_from_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.send_mode, "put_many_repeated")
        self.assertEqual(record.batch_size, 2)
        self.assertEqual(record.messages_per_second, 8.0)
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, put_from_bench._put_many_repeated_producer)
        self.assertEqual(FakeProcess.created[0].args[1:4], (4, 8, 2))
        self.assertIs(FakeProcess.created[1].target, bench._consumer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(FakeProcess.created[0].args[0].was_closed)

    def test_put_from_benchmark_mode_uses_selected_queue_factory_without_live_queue(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            def __init__(self, capacity: int, slot_size: int) -> None:
                self.capacity = capacity
                self.slot_size = slot_size
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue(16, 4)
        factory_calls: list[tuple[int, int, int]] = []
        ready_counts: list[int] = []
        perf_counter_values = iter([30.0, 32.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def fake_queue_factory(capacity: int, slot_size: int, payload_size: int) -> FakeQueue:
            factory_calls.append((capacity, slot_size, payload_size))
            return fake_queue

        original_get_context = put_from_bench.mp.get_context
        original_wait_for_ready = put_from_bench._wait_for_ready
        original_perf_counter = put_from_bench.time.perf_counter
        original_build_profile = put_from_bench.fast_build_profile
        try:
            put_from_bench.mp.get_context = fake_get_context
            put_from_bench._wait_for_ready = fake_wait_for_ready
            put_from_bench.time.perf_counter = lambda: next(perf_counter_values)
            put_from_bench.fast_build_profile = lambda: "release"

            record = put_from_bench._bench_mode(
                "fast_multiprocessing.SpscQueue",
                fake_queue_factory,
                "put_many_repeated",
                8,
                4,
                16,
                4,
                2,
            )
        finally:
            put_from_bench.mp.get_context = original_get_context
            put_from_bench._wait_for_ready = original_wait_for_ready
            put_from_bench.time.perf_counter = original_perf_counter
            put_from_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.queue, "fast_multiprocessing.SpscQueue")
        self.assertEqual(record.send_mode, "put_many_repeated")
        self.assertEqual(record.messages_per_second, 4.0)
        self.assertEqual(factory_calls, [(16, 4, 4)])
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, put_from_bench._put_many_repeated_producer)
        self.assertIs(FakeProcess.created[1].target, bench._consumer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_put_from_benchmark_fixed_from_bytes_mode_uses_fixed_signature(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            def __init__(self, capacity: int, slot_size: int) -> None:
                self.capacity = capacity
                self.slot_size = slot_size
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue(16, 4)
        perf_counter_values = iter([40.0, 41.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        original_get_context = put_from_bench.mp.get_context
        original_wait_for_ready = put_from_bench._wait_for_ready
        original_perf_counter = put_from_bench.time.perf_counter
        original_build_profile = put_from_bench.fast_build_profile
        try:
            put_from_bench.mp.get_context = fake_get_context
            put_from_bench._wait_for_ready = lambda _ready_queue, _count: None
            put_from_bench.time.perf_counter = lambda: next(perf_counter_values)
            put_from_bench.fast_build_profile = lambda: "release"

            record = put_from_bench._bench_mode(
                "fast_multiprocessing.FixedQueue",
                lambda capacity, slot_size, payload_size: fake_queue,
                "put_many_from_bytes",
                8,
                4,
                16,
                4,
                2,
            )
        finally:
            put_from_bench.mp.get_context = original_get_context
            put_from_bench._wait_for_ready = original_wait_for_ready
            put_from_bench.time.perf_counter = original_perf_counter
            put_from_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.queue, "fast_multiprocessing.FixedQueue")
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(
            FakeProcess.created[0].target,
            put_from_bench._put_many_from_bytes_fixed_producer,
        )
        self.assertEqual(FakeProcess.created[0].args[1:4], (4, 8, 2))
        self.assertIs(FakeProcess.created[1].target, bench._consumer)
        self.assertTrue(fake_queue.was_closed)

    def test_put_from_benchmark_send_mode_support_matches_queue_api(self) -> None:
        self.assertTrue(
            put_from_bench._supports_send_mode("fast_multiprocessing.Queue", "put_from")
        )
        self.assertTrue(
            put_from_bench._supports_send_mode("fast_multiprocessing.SpscQueue", "put_from")
        )
        self.assertTrue(
            put_from_bench._supports_send_mode(
                "fast_multiprocessing.SpscQueue",
                "put_many_from_bytes",
            )
        )
        self.assertTrue(
            put_from_bench._supports_send_mode(
                "fast_multiprocessing.SpscQueue",
                "put_many_repeated",
            )
        )

    def test_put_from_benchmark_main_defaults_to_queue_family_comparison(self) -> None:
        calls: list[tuple[str, str]] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            send_mode,
            messages,
            payload_size,
            capacity,
            slot_size,
            batch_size,
        ):
            calls.append((queue_name, send_mode))
            return put_from_bench.PutFromBenchResult(
                queue=queue_name,
                send_mode=send_mode,
                payload_size=payload_size,
                messages=messages,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=1.0,
                python_version="3.test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_argv = sys.argv
        original_bench_mode = put_from_bench._bench_mode
        try:
            sys.argv = [
                "bench_put_from.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacity",
                "16",
                "--slot-size",
                "4",
                "--batch-size",
                "2",
                "--json-only",
            ]
            put_from_bench._bench_mode = fake_bench_mode
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                put_from_bench.main()
        finally:
            sys.argv = original_argv
            put_from_bench._bench_mode = original_bench_mode

        records = json.loads(output.getvalue())
        self.assertEqual(
            calls,
            [
                ("fast_multiprocessing.Queue", "bytes"),
                ("fast_multiprocessing.Queue", "bytes_from_reusable"),
                ("fast_multiprocessing.Queue", "put_from"),
                ("fast_multiprocessing.Queue", "put_many_from"),
                ("fast_multiprocessing.Queue", "put_many_from_bytes"),
                ("fast_multiprocessing.Queue", "put_many_repeated"),
                ("fast_multiprocessing.SpscQueue", "bytes"),
                ("fast_multiprocessing.SpscQueue", "bytes_from_reusable"),
                ("fast_multiprocessing.SpscQueue", "put_from"),
                ("fast_multiprocessing.SpscQueue", "put_many_from"),
                ("fast_multiprocessing.SpscQueue", "put_many_from_bytes"),
                ("fast_multiprocessing.SpscQueue", "put_many_repeated"),
                ("fast_multiprocessing.FixedQueue", "bytes"),
                ("fast_multiprocessing.FixedQueue", "bytes_from_reusable"),
                ("fast_multiprocessing.FixedQueue", "put_from"),
                ("fast_multiprocessing.FixedQueue", "put_many_from"),
                ("fast_multiprocessing.FixedQueue", "put_many_from_bytes"),
                ("fast_multiprocessing.FixedQueue", "put_many_repeated"),
                ("fast_multiprocessing.FixedSpscQueue", "bytes"),
                ("fast_multiprocessing.FixedSpscQueue", "bytes_from_reusable"),
                ("fast_multiprocessing.FixedSpscQueue", "put_from"),
                ("fast_multiprocessing.FixedSpscQueue", "put_many_from"),
                ("fast_multiprocessing.FixedSpscQueue", "put_many_from_bytes"),
                ("fast_multiprocessing.FixedSpscQueue", "put_many_repeated"),
            ],
        )
        self.assertEqual(len(records), len(calls))
        self.assertIn(
            ("fast_multiprocessing.SpscQueue", "put_from"),
            {(record["queue"], record["send_mode"]) for record in records},
        )

    def test_tiny_benchmark_outputs_json_records(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "8",
                "--payload-size",
                "8",
                "--capacity",
                "4",
                "--topology",
                "spsc",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertIsInstance(records, list)
        self.assertTrue(records)
        self.assertIn(
            "fast_multiprocessing.SpscQueue",
            {record["queue"] for record in records},
        )
        self.assertIn(
            "fast_multiprocessing.FixedSpscQueue",
            {record["queue"] for record in records},
        )
        required = {
            "queue",
            "topology",
            "payload_size",
            "messages",
            "producers",
            "consumers",
            "messages_per_second",
            "mib_per_second",
            "latency_p50_us",
            "latency_p99_us",
            "roundtrip_p50_us",
            "roundtrip_p99_us",
            "python_version",
            "platform",
            "start_method",
            "fast_multiprocessing_build_profile",
            "torch_version",
        }
        for record in records:
            self.assertTrue(required.issubset(record))
            self.assertGreaterEqual(record["latency_p50_us"], 0.0)
            self.assertGreaterEqual(record["latency_p99_us"], record["latency_p50_us"])
            self.assertGreaterEqual(record["roundtrip_p50_us"], 0.0)
            self.assertGreaterEqual(record["roundtrip_p99_us"], record["roundtrip_p50_us"])
            self.assertIn(record["fast_multiprocessing_build_profile"], {"debug", "release"})
            if record["torch_available"]:
                self.assertIsInstance(record["torch_version"], str)
                self.assertTrue(record["torch_version"])
            else:
                self.assertIsNone(record["torch_version"])

    def test_tiny_mpsc_benchmark_excludes_fixed_spsc_queue(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "8",
                "--payload-size",
                "8",
                "--capacity",
                "4",
                "--topology",
                "mpsc",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertNotIn(
            "fast_multiprocessing.FixedSpscQueue",
            {record["queue"] for record in records},
        )

    def test_get_into_benchmark_outputs_json_records(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_get_into.py",
                "--messages",
                "8",
                "--payload-size",
                "8",
                "--capacity",
                "4",
                "--slot-size",
                "8",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(
            {record["receive_mode"] for record in records},
            {"bytes", "get_into", "get_into_memoryview"},
        )
        self.assertEqual(
            {record["queue"] for record in records},
            {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.SpscQueue",
                "fast_multiprocessing.FixedQueue",
                "fast_multiprocessing.FixedSpscQueue",
            },
        )
        for record in records:
            self.assertGreater(record["messages_per_second"], 0.0)
            self.assertIn(record["fast_multiprocessing_build_profile"], {"debug", "release"})

    def test_get_into_benchmark_mode_uses_selected_queue_factory_without_live_queue(self) -> None:
        import benchmarks.bench_get_into as get_into_bench

        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            def __init__(self) -> None:
                self.slot_size = 4
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        factory_calls: list[tuple[int, int, int]] = []
        perf_counter_values = iter([50.0, 52.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_queue_factory(capacity: int, slot_size: int, payload_size: int) -> FakeQueue:
            factory_calls.append((capacity, slot_size, payload_size))
            return fake_queue

        original_get_context = get_into_bench.mp.get_context
        original_wait_for_ready = get_into_bench._wait_for_ready
        original_perf_counter = get_into_bench.time.perf_counter
        original_build_profile = get_into_bench.fast_build_profile
        try:
            get_into_bench.mp.get_context = fake_get_context
            get_into_bench._wait_for_ready = lambda _ready_queue, _count: None
            get_into_bench.time.perf_counter = lambda: next(perf_counter_values)
            get_into_bench.fast_build_profile = lambda: "release"

            record = get_into_bench._bench_mode(
                "fast_multiprocessing.FixedSpscQueue",
                fake_queue_factory,
                "get_into",
                8,
                4,
                16,
                16,
            )
        finally:
            get_into_bench.mp.get_context = original_get_context
            get_into_bench._wait_for_ready = original_wait_for_ready
            get_into_bench.time.perf_counter = original_perf_counter
            get_into_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.queue, "fast_multiprocessing.FixedSpscQueue")
        self.assertEqual(record.receive_mode, "get_into")
        self.assertEqual(record.slot_size, 4)
        self.assertEqual(record.messages_per_second, 4.0)
        self.assertEqual(factory_calls, [(16, 16, 4)])
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, get_into_bench._get_into_consumer)
        self.assertEqual(FakeProcess.created[0].args[2], 4)
        self.assertIs(FakeProcess.created[1].target, get_into_bench._producer)
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_get_into_benchmark_main_defaults_to_queue_family_comparison(self) -> None:
        import benchmarks.bench_get_into as get_into_bench

        calls: list[tuple[str, str]] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            receive_mode,
            messages,
            payload_size,
            capacity,
            slot_size,
        ):
            calls.append((queue_name, receive_mode))
            return get_into_bench.GetIntoBenchResult(
                queue=queue_name,
                receive_mode=receive_mode,
                payload_size=payload_size,
                messages=messages,
                capacity=capacity,
                slot_size=slot_size,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=1.0,
                python_version="3.test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_argv = sys.argv
        original_bench_mode = get_into_bench._bench_mode
        try:
            sys.argv = [
                "bench_get_into.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacity",
                "16",
                "--slot-size",
                "4",
                "--json-only",
            ]
            get_into_bench._bench_mode = fake_bench_mode
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                get_into_bench.main()
        finally:
            sys.argv = original_argv
            get_into_bench._bench_mode = original_bench_mode

        records = json.loads(output.getvalue())
        self.assertEqual(
            calls,
            [
                ("fast_multiprocessing.Queue", "bytes"),
                ("fast_multiprocessing.Queue", "get_into"),
                ("fast_multiprocessing.Queue", "get_into_memoryview"),
                ("fast_multiprocessing.SpscQueue", "bytes"),
                ("fast_multiprocessing.SpscQueue", "get_into"),
                ("fast_multiprocessing.SpscQueue", "get_into_memoryview"),
                ("fast_multiprocessing.FixedQueue", "bytes"),
                ("fast_multiprocessing.FixedQueue", "get_into"),
                ("fast_multiprocessing.FixedQueue", "get_into_memoryview"),
                ("fast_multiprocessing.FixedSpscQueue", "bytes"),
                ("fast_multiprocessing.FixedSpscQueue", "get_into"),
                ("fast_multiprocessing.FixedSpscQueue", "get_into_memoryview"),
            ],
        )
        self.assertEqual(len(records), len(calls))

    def test_batch_benchmark_outputs_json_records(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "8",
                "--batch-size",
                "4",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(
            {record["mode"] for record in records},
            {
                "single",
                "batch",
                "batch_into",
                "batch_into_lengths",
                "batch_into_count",
                "batch_repeated_into_lengths",
                "batch_repeated_into_count",
                "batch_from_into_count",
                "batch_from_into_lengths",
                "batch_from_bytes_into_count",
                "batch_from_bytes_into_lengths",
                "batch_from_bytes_fixed_into_lengths_unchecked",
                "batch_from_packed_into_count",
                "batch_from_fixed_into_count_unchecked",
                "batch_from_bytes_fixed_into_count_unchecked",
                "batch_from_bytes_fixed_into_lengths",
                "batch_repeated_fixed_into_lengths",
                "batch_repeated_fixed_into_count_unchecked",
                "batch_repeated_fixed_into_lengths_unchecked",
            },
        )
        self.assertEqual(
            {record["queue"] for record in records},
            {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.SpscQueue",
                "fast_multiprocessing.FixedQueue",
                "fast_multiprocessing.FixedSpscQueue",
            },
        )
        for record in records:
            self.assertEqual(record["batch_size"], 4)
            self.assertGreater(record["messages_per_second"], 0.0)
            self.assertIn(record["fast_multiprocessing_build_profile"], {"debug", "release"})

    def test_batch_benchmark_topology_counts_and_message_splits(self) -> None:
        self.assertEqual(batch_bench._topology_process_counts("spsc"), (1, 1))
        self.assertEqual(batch_bench._topology_process_counts("mpsc"), (4, 1))
        self.assertEqual(batch_bench._topology_process_counts("mpmc"), (4, 4))

        self.assertEqual(
            batch_bench._split_topology_messages(16, "mpmc"),
            (4, 4, 4, 4),
        )
        with self.assertRaisesRegex(ValueError, "divide evenly"):
            batch_bench._split_topology_messages(10, "mpmc")

    def test_batch_benchmark_rejects_uneven_topology_messages_before_queue_creation(
        self,
    ) -> None:
        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            raise AssertionError("queue factory should not be called")

        with self.assertRaisesRegex(ValueError, "divide evenly"):
            batch_bench._bench_mode(
                "fast_multiprocessing.Queue",
                queue_factory,
                "batch_into_count",
                "mpmc",
                10,
                8,
                4,
                8,
                8,
                None,
            )

    def test_batch_benchmark_filters_spsc_queues_for_multi_process_topology(self) -> None:
        factories = batch_bench._queue_factories_for_selection(
            queue_selection="all",
            topology="mpmc",
        )
        self.assertEqual(
            {queue_name for queue_name, _queue_factory, _supports_claim_limit in factories},
            {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.FixedQueue",
            },
        )

    def test_batch_benchmark_length_buffer_mode_supports_fixed_queues(self) -> None:
        self.assertTrue(
            batch_bench._supports_mode(
                "fast_multiprocessing.Queue",
                "batch_into_lengths",
            )
        )
        self.assertTrue(
            batch_bench._supports_mode(
                "fast_multiprocessing.SpscQueue",
                "batch_into_lengths",
            )
        )
        self.assertTrue(
            batch_bench._supports_mode(
                "fast_multiprocessing.FixedQueue",
                "batch_into_lengths",
            )
        )
        self.assertTrue(
            batch_bench._supports_mode(
                "fast_multiprocessing.FixedSpscQueue",
                "batch_into_lengths",
            )
        )

    def test_batch_benchmark_fixed_only_modes_remain_fixed_only(self) -> None:
        fixed_only_modes = {
            "batch_from_bytes_fixed_into_lengths",
            "batch_repeated_fixed_into_lengths",
        }
        for mode in fixed_only_modes:
            with self.subTest(mode=mode):
                self.assertFalse(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.Queue",
                        mode,
                    )
                )
                self.assertFalse(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.SpscQueue",
                        mode,
                    )
                )
                self.assertTrue(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.FixedQueue",
                        mode,
                    )
                )
                self.assertTrue(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.FixedSpscQueue",
                        mode,
                    )
                )

    def test_batch_benchmark_bytes_fixed_count_mode_supports_all_queues(self) -> None:
        for queue_name in {
            "fast_multiprocessing.Queue",
            "fast_multiprocessing.SpscQueue",
            "fast_multiprocessing.FixedQueue",
            "fast_multiprocessing.FixedSpscQueue",
        }:
            with self.subTest(queue_name=queue_name):
                self.assertTrue(
                    batch_bench._supports_mode(
                        queue_name,
                        "batch_from_bytes_fixed_into_count_unchecked",
                    )
                )

    def test_batch_benchmark_bytes_fixed_length_mode_supports_all_queues(self) -> None:
        for queue_name in {
            "fast_multiprocessing.Queue",
            "fast_multiprocessing.SpscQueue",
            "fast_multiprocessing.FixedQueue",
            "fast_multiprocessing.FixedSpscQueue",
        }:
            with self.subTest(queue_name=queue_name):
                self.assertTrue(
                    batch_bench._supports_mode(
                        queue_name,
                        "batch_from_bytes_fixed_into_lengths_unchecked",
                    )
                )

    def test_batch_benchmark_repeated_fixed_count_mode_supports_all_queues(self) -> None:
        for queue_name in {
            "fast_multiprocessing.Queue",
            "fast_multiprocessing.SpscQueue",
            "fast_multiprocessing.FixedQueue",
            "fast_multiprocessing.FixedSpscQueue",
        }:
            with self.subTest(queue_name=queue_name):
                self.assertTrue(
                    batch_bench._supports_mode(
                        queue_name,
                        "batch_repeated_fixed_into_count_unchecked",
                    )
                )

    def test_batch_benchmark_repeated_fixed_length_mode_supports_all_queues(self) -> None:
        for queue_name in {
            "fast_multiprocessing.Queue",
            "fast_multiprocessing.SpscQueue",
            "fast_multiprocessing.FixedQueue",
            "fast_multiprocessing.FixedSpscQueue",
        }:
            with self.subTest(queue_name=queue_name):
                self.assertTrue(
                    batch_bench._supports_mode(
                        queue_name,
                        "batch_repeated_fixed_into_lengths_unchecked",
                    )
                )

    def test_batch_benchmark_variable_bytes_modes_skip_fixed_queues(self) -> None:
        for mode in {
            "batch_from_bytes_into_count",
            "batch_from_bytes_into_lengths",
        }:
            with self.subTest(mode=mode):
                self.assertTrue(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.Queue",
                        mode,
                    )
                )
                self.assertTrue(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.SpscQueue",
                        mode,
                    )
                )
                self.assertFalse(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.FixedQueue",
                        mode,
                    )
                )
                self.assertFalse(
                    batch_bench._supports_mode(
                        "fast_multiprocessing.FixedSpscQueue",
                        mode,
                    )
                )

    def test_batch_benchmark_all_modes_include_from_length_mode(self) -> None:
        calls: list[str] = []

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            raise AssertionError("fake _bench_mode should not construct the queue")

        def fake_queue_factories(_queue_selection: str, _topology: str):
            return [("fast_multiprocessing.SpscQueue", queue_factory, False)]

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(mode)
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_queue_factories = batch_bench._queue_factories_for_selection
        original_bench_mode = batch_bench._bench_mode
        original_argv = sys.argv
        try:
            batch_bench._queue_factories_for_selection = fake_queue_factories
            batch_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_batch.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacity",
                "16",
                "--batch-size",
                "2",
                "--queue",
                "spsc",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                batch_bench.main()
        finally:
            batch_bench._queue_factories_for_selection = original_queue_factories
            batch_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertIn("batch_from_into_lengths", calls)
        self.assertIn("batch_from_bytes_into_count", calls)
        self.assertIn("batch_from_bytes_into_lengths", calls)
        self.assertIn("batch_from_bytes_fixed_into_lengths_unchecked", calls)
        self.assertIn("batch_from_bytes_fixed_into_count_unchecked", calls)
        self.assertIn("batch_repeated_fixed_into_lengths_unchecked", calls)

    def test_batch_benchmark_can_append_torch_baseline_record(self) -> None:
        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            raise AssertionError("fake _bench_mode should not construct the queue")

        def fake_queue_factories(_queue_selection: str, _topology: str):
            return [("fast_multiprocessing.SpscQueue", queue_factory, False)]

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        def fake_torch_baseline(
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
        ) -> batch_bench.BatchBenchResult:
            return batch_bench.BatchBenchResult(
                queue="torch.multiprocessing.Queue",
                mode="single_reference",
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=None,
                seconds=2.0,
                messages_per_second=float(messages) / 2.0,
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_queue_factories = batch_bench._queue_factories_for_selection
        original_bench_mode = batch_bench._bench_mode
        original_torch_baseline = batch_bench._bench_torch_baseline
        original_argv = sys.argv
        try:
            batch_bench._queue_factories_for_selection = fake_queue_factories
            batch_bench._bench_mode = fake_bench_mode
            batch_bench._bench_torch_baseline = fake_torch_baseline
            sys.argv = [
                "bench_batch.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacity",
                "16",
                "--batch-size",
                "2",
                "--queue",
                "spsc",
                "--mode",
                "batch_repeated_fixed_into_lengths_unchecked",
                "--include-torch-baseline",
                "--json-only",
            ]
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                batch_bench.main()
        finally:
            batch_bench._queue_factories_for_selection = original_queue_factories
            batch_bench._bench_mode = original_bench_mode
            batch_bench._bench_torch_baseline = original_torch_baseline
            sys.argv = original_argv

        records = json.loads(stdout.getvalue())
        self.assertEqual(
            [(record["queue"], record["mode"]) for record in records],
            [
                (
                    "fast_multiprocessing.SpscQueue",
                    "batch_repeated_fixed_into_lengths_unchecked",
                ),
                ("torch.multiprocessing.Queue", "single_reference"),
            ],
        )

    def test_fixed_spsc_sweep_defaults_to_bytes_send_mode(self) -> None:
        calls: list[dict[str, object]] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(
                {
                    "queue_name": queue_name,
                    "mode": mode,
                    "topology": topology,
                    "messages": messages,
                    "payload_size": payload_size,
                    "batch_size": batch_size,
                    "capacity": capacity,
                    "slot_size": slot_size,
                    "producer_claim_limit": producer_claim_limit,
                }
            )
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(
            calls,
            [
                {
                    "queue_name": "fast_multiprocessing.FixedSpscQueue",
                    "mode": "batch_from_bytes_fixed_into_count_unchecked",
                    "topology": "spsc",
                    "messages": 8,
                    "payload_size": 4,
                    "batch_size": 2,
                    "capacity": 16,
                    "slot_size": 4,
                    "producer_claim_limit": None,
                }
            ],
        )

    def test_fixed_spsc_sweep_accepts_explicit_mode(self) -> None:
        calls: list[str] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(mode)
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(calls, ["batch_from_fixed_into_count_unchecked"])

    def test_fixed_spsc_sweep_accepts_length_buffer_mode(self) -> None:
        calls: list[str] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(mode)
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2",
                "--mode",
                "batch_from_bytes_fixed_into_lengths",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(calls, ["batch_from_bytes_fixed_into_lengths"])

    def test_fixed_spsc_sweep_accepts_repeated_length_buffer_mode(self) -> None:
        calls: list[str] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(mode)
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2",
                "--mode",
                "batch_repeated_fixed_into_lengths",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(calls, ["batch_repeated_fixed_into_lengths"])

    def test_fixed_spsc_sweep_accepts_repeated_unchecked_length_buffer_mode(self) -> None:
        self.assertEqual(
            fixed_spsc_sweep_bench._parse_modes(
                "batch_repeated_fixed_into_lengths_unchecked"
            ),
            ["batch_repeated_fixed_into_lengths_unchecked"],
        )

    def test_fixed_spsc_sweep_accepts_from_length_buffer_mode(self) -> None:
        calls: list[str] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append(mode)
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2",
                "--mode",
                "batch_from_into_lengths",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(calls, ["batch_from_into_lengths"])

    def test_fixed_spsc_sweep_accepts_multiple_modes(self) -> None:
        calls: list[tuple[str, int, int]] = []

        def fake_bench_mode(
            queue_name,
            _queue_factory,
            mode,
            topology,
            messages,
            payload_size,
            batch_size,
            capacity,
            slot_size,
            producer_claim_limit,
        ) -> batch_bench.BatchBenchResult:
            calls.append((mode, capacity, batch_size))
            return batch_bench.BatchBenchResult(
                queue=queue_name,
                mode=mode,
                topology=topology,
                payload_size=payload_size,
                messages=messages,
                producers=1,
                consumers=1,
                batch_size=batch_size,
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
                seconds=1.0,
                messages_per_second=float(messages),
                mib_per_second=0.0,
                python_version="test",
                platform="test",
                machine="test",
                start_method="spawn",
                fast_multiprocessing_build_profile="release",
            )

        original_bench_mode = fixed_spsc_sweep_bench._bench_mode
        original_argv = sys.argv
        try:
            fixed_spsc_sweep_bench._bench_mode = fake_bench_mode
            sys.argv = [
                "bench_fixed_spsc_sweep.py",
                "--messages",
                "8",
                "--payload-size",
                "4",
                "--capacities",
                "16",
                "--batch-sizes",
                "2,4",
                "--modes",
                "batch_from_bytes_fixed_into_count_unchecked,batch_repeated_fixed_into_lengths",
                "--json-only",
            ]
            with contextlib.redirect_stdout(io.StringIO()):
                fixed_spsc_sweep_bench.main()
        finally:
            fixed_spsc_sweep_bench._bench_mode = original_bench_mode
            sys.argv = original_argv

        self.assertEqual(
            calls,
            [
                ("batch_from_bytes_fixed_into_count_unchecked", 16, 2),
                ("batch_from_bytes_fixed_into_count_unchecked", 16, 4),
                ("batch_repeated_fixed_into_lengths", 16, 2),
                ("batch_repeated_fixed_into_lengths", 16, 4),
            ],
        )

    def test_batch_benchmark_fixed_bytes_length_mode_uses_length_buffer_consumer(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            slot_size = 4

            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            return fake_queue

        original_get_context = batch_bench.mp.get_context
        original_wait_for_ready = batch_bench._wait_for_ready
        original_perf_counter = batch_bench.time.perf_counter
        original_build_profile = batch_bench.fast_build_profile
        try:
            batch_bench.mp.get_context = fake_get_context
            batch_bench._wait_for_ready = fake_wait_for_ready
            batch_bench.time.perf_counter = lambda: next(perf_counter_values)
            batch_bench.fast_build_profile = lambda: "release"

            record = batch_bench._bench_mode(
                "fast_multiprocessing.FixedSpscQueue",
                queue_factory,
                "batch_from_bytes_fixed_into_lengths",
                "spsc",
                8,
                4,
                2,
                4,
                4,
                None,
            )
        finally:
            batch_bench.mp.get_context = original_get_context
            batch_bench._wait_for_ready = original_wait_for_ready
            batch_bench.time.perf_counter = original_perf_counter
            batch_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.mode, "batch_from_bytes_fixed_into_lengths")
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, batch_bench._batch_into_lengths_consumer)
        self.assertIs(FakeProcess.created[1].target, batch_bench._batch_from_bytes_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_repeated_fixed_length_mode_uses_length_buffer_consumer(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            slot_size = 4

            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            return fake_queue

        original_get_context = batch_bench.mp.get_context
        original_wait_for_ready = batch_bench._wait_for_ready
        original_perf_counter = batch_bench.time.perf_counter
        original_build_profile = batch_bench.fast_build_profile
        try:
            batch_bench.mp.get_context = fake_get_context
            batch_bench._wait_for_ready = fake_wait_for_ready
            batch_bench.time.perf_counter = lambda: next(perf_counter_values)
            batch_bench.fast_build_profile = lambda: "release"

            record = batch_bench._bench_mode(
                "fast_multiprocessing.FixedSpscQueue",
                queue_factory,
                "batch_repeated_fixed_into_lengths",
                "spsc",
                8,
                4,
                2,
                4,
                4,
                None,
            )
        finally:
            batch_bench.mp.get_context = original_get_context
            batch_bench._wait_for_ready = original_wait_for_ready
            batch_bench.time.perf_counter = original_perf_counter
            batch_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.mode, "batch_repeated_fixed_into_lengths")
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, batch_bench._batch_into_lengths_consumer)
        self.assertIs(FakeProcess.created[1].target, batch_bench._batch_repeated_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_mode_uses_selected_topology(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            slot_size = 8

            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            return fake_queue

        original_get_context = batch_bench.mp.get_context
        original_wait_for_ready = batch_bench._wait_for_ready
        original_perf_counter = batch_bench.time.perf_counter
        original_build_profile = batch_bench.fast_build_profile
        try:
            batch_bench.mp.get_context = fake_get_context
            batch_bench._wait_for_ready = fake_wait_for_ready
            batch_bench.time.perf_counter = lambda: next(perf_counter_values)
            batch_bench.fast_build_profile = lambda: "release"

            record = batch_bench._bench_mode(
                "fast_multiprocessing.Queue",
                queue_factory,
                "batch_into_count",
                "mpmc",
                16,
                8,
                4,
                8,
                8,
                None,
            )
        finally:
            batch_bench.mp.get_context = original_get_context
            batch_bench._wait_for_ready = original_wait_for_ready
            batch_bench.time.perf_counter = original_perf_counter
            batch_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.topology, "mpmc")
        self.assertEqual(record.producers, 4)
        self.assertEqual(record.consumers, 4)
        self.assertEqual(record.messages, 16)
        self.assertEqual(record.messages_per_second, 8.0)
        self.assertEqual(len(FakeProcess.created), 8)
        self.assertTrue(all(process.was_started for process in FakeProcess.created))
        self.assertTrue(all(process.was_joined for process in FakeProcess.created))
        self.assertTrue(
            all(
                process.target is batch_bench._batch_into_count_consumer
                for process in FakeProcess.created[:4]
            )
        )
        self.assertTrue(
            all(
                process.target is batch_bench._batch_producer
                for process in FakeProcess.created[4:]
            )
        )
        self.assertEqual(ready_counts, [8])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_repeated_length_mode_uses_length_buffer_consumer(self) -> None:
        class FakeEvent:
            def __init__(self) -> None:
                self.was_set = False

            def set(self) -> None:
                self.was_set = True

        class FakeReadyQueue:
            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        class FakeProcess:
            created: list["FakeProcess"] = []

            def __init__(self, target, args) -> None:
                self.target = target
                self.args = args
                self.exitcode = 0
                self.was_started = False
                self.was_joined = False
                FakeProcess.created.append(self)

            def start(self) -> None:
                self.was_started = True

            def join(self) -> None:
                self.was_joined = True

        class FakeContext:
            def __init__(self) -> None:
                self.event = FakeEvent()
                self.ready_queue = FakeReadyQueue()

            def Event(self) -> FakeEvent:
                return self.event

            def Queue(self) -> FakeReadyQueue:
                return self.ready_queue

            def Process(self, target, args) -> FakeProcess:
                return FakeProcess(target, args)

        class FakeQueue:
            slot_size = 4

            def __init__(self) -> None:
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True

        fake_context = FakeContext()
        fake_queue = FakeQueue()
        ready_counts: list[int] = []
        perf_counter_values = iter([10.0, 12.0])

        def fake_get_context(method: str) -> FakeContext:
            self.assertEqual(method, "spawn")
            return fake_context

        def fake_wait_for_ready(_ready_queue, count: int) -> None:
            ready_counts.append(count)

        def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
            return fake_queue

        original_get_context = batch_bench.mp.get_context
        original_wait_for_ready = batch_bench._wait_for_ready
        original_perf_counter = batch_bench.time.perf_counter
        original_build_profile = batch_bench.fast_build_profile
        try:
            batch_bench.mp.get_context = fake_get_context
            batch_bench._wait_for_ready = fake_wait_for_ready
            batch_bench.time.perf_counter = lambda: next(perf_counter_values)
            batch_bench.fast_build_profile = lambda: "release"

            record = batch_bench._bench_mode(
                "fast_multiprocessing.SpscQueue",
                queue_factory,
                "batch_repeated_into_lengths",
                "spsc",
                8,
                4,
                2,
                4,
                4,
                None,
            )
        finally:
            batch_bench.mp.get_context = original_get_context
            batch_bench._wait_for_ready = original_wait_for_ready
            batch_bench.time.perf_counter = original_perf_counter
            batch_bench.fast_build_profile = original_build_profile

        self.assertEqual(record.mode, "batch_repeated_into_lengths")
        self.assertEqual(len(FakeProcess.created), 2)
        self.assertIs(FakeProcess.created[0].target, batch_bench._batch_into_lengths_consumer)
        self.assertIs(FakeProcess.created[1].target, batch_bench._batch_repeated_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_length_mode_uses_length_buffer_consumer(self) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes("batch_from_into_lengths")

        self.assertEqual(record.mode, "batch_from_into_lengths")
        self.assertEqual(len(processes), 2)
        self.assertIs(processes[0].target, batch_bench._batch_into_lengths_consumer)
        self.assertIs(processes[1].target, batch_bench._batch_from_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_bytes_count_mode_uses_bytes_producer(self) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes("batch_from_bytes_into_count")

        self.assertEqual(record.mode, "batch_from_bytes_into_count")
        self.assertEqual(len(processes), 2)
        self.assertIs(processes[0].target, batch_bench._batch_into_count_consumer)
        self.assertIs(processes[1].target, batch_bench._batch_from_bytes_variable_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_bytes_length_mode_uses_length_buffer_consumer(self) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes("batch_from_bytes_into_lengths")

        self.assertEqual(record.mode, "batch_from_bytes_into_lengths")
        self.assertEqual(len(processes), 2)
        self.assertIs(processes[0].target, batch_bench._batch_into_lengths_consumer)
        self.assertIs(processes[1].target, batch_bench._batch_from_bytes_variable_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_bytes_fixed_length_mode_uses_unchecked_length_consumer(
        self,
    ) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes(
            "batch_from_bytes_fixed_into_lengths_unchecked"
        )

        self.assertEqual(record.mode, "batch_from_bytes_fixed_into_lengths_unchecked")
        self.assertEqual(len(processes), 2)
        self.assertIs(
            processes[0].target,
            batch_bench._batch_fixed_into_lengths_unchecked_consumer,
        )
        self.assertIs(processes[1].target, batch_bench._batch_from_bytes_variable_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_bytes_fixed_length_mode_uses_fixed_bytes_producer_for_fixed_queues(
        self,
    ) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes(
            "batch_from_bytes_fixed_into_lengths_unchecked",
            queue_name="fast_multiprocessing.FixedSpscQueue",
        )

        self.assertEqual(record.mode, "batch_from_bytes_fixed_into_lengths_unchecked")
        self.assertEqual(len(processes), 2)
        self.assertIs(
            processes[0].target,
            batch_bench._batch_fixed_into_lengths_unchecked_consumer,
        )
        self.assertIs(processes[1].target, batch_bench._batch_from_bytes_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_repeated_fixed_length_mode_uses_unchecked_length_consumer(
        self,
    ) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes(
            "batch_repeated_fixed_into_lengths_unchecked"
        )

        self.assertEqual(record.mode, "batch_repeated_fixed_into_lengths_unchecked")
        self.assertEqual(len(processes), 2)
        self.assertIs(
            processes[0].target,
            batch_bench._batch_fixed_into_lengths_unchecked_consumer,
        )
        self.assertIs(processes[1].target, batch_bench._batch_repeated_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_from_bytes_fixed_count_mode_uses_variable_bytes_producer_for_variable_queues(
        self,
    ) -> None:
        (
            record,
            processes,
            ready_counts,
            fake_context,
            fake_queue,
        ) = self._run_batch_mode_with_fake_processes(
            "batch_from_bytes_fixed_into_count_unchecked",
            queue_name="fast_multiprocessing.SpscQueue",
        )

        self.assertEqual(record.mode, "batch_from_bytes_fixed_into_count_unchecked")
        self.assertEqual(len(processes), 2)
        self.assertIs(
            processes[0].target,
            batch_bench._batch_fixed_into_count_unchecked_consumer,
        )
        self.assertIs(processes[1].target, batch_bench._batch_from_bytes_variable_producer)
        self.assertEqual(ready_counts, [2])
        self.assertTrue(fake_context.event.was_set)
        self.assertTrue(fake_context.ready_queue.was_closed)
        self.assertTrue(fake_queue.was_closed)

    def test_batch_benchmark_rejects_spsc_queue_for_mpsc_topology_before_queue_creation(
        self,
    ) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "spsc",
                "--topology",
                "mpsc",
                "--mode",
                "batch_into_count",
                "--json-only",
            ],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("topology is only supported", completed.stderr)

    def test_batch_benchmark_can_filter_queue_and_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "spsc",
                "--mode",
                "batch_from_into_count",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.SpscQueue")
        self.assertEqual(records[0]["mode"], "batch_from_into_count")

    def test_batch_benchmark_can_run_repeated_send_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "spsc",
                "--mode",
                "batch_repeated_into_count",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.SpscQueue")
        self.assertEqual(records[0]["mode"], "batch_repeated_into_count")

    def test_batch_benchmark_can_run_length_buffer_receive_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_into_lengths",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.Queue")
        self.assertEqual(records[0]["mode"], "batch_into_lengths")

    def test_batch_benchmark_can_run_packed_receive_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "16",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_from_packed_into_count",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.Queue")
        self.assertEqual(records[0]["mode"], "batch_from_packed_into_count")

    def test_batch_benchmark_can_run_fixed_unchecked_receive_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "16",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.Queue")
        self.assertEqual(records[0]["mode"], "batch_from_fixed_into_count_unchecked")

    def test_batch_benchmark_defaults_slot_size_to_payload_size(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["slot_size"], 8)

    def test_batch_benchmark_can_run_fixed_spsc_queue(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "fixed-spsc",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.FixedSpscQueue")
        self.assertEqual(records[0]["mode"], "batch_from_fixed_into_count_unchecked")

    def test_batch_benchmark_can_run_fixed_spsc_bytes_send_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "fixed-spsc",
                "--mode",
                "batch_from_bytes_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.FixedSpscQueue")
        self.assertEqual(records[0]["mode"], "batch_from_bytes_fixed_into_count_unchecked")

    def test_batch_benchmark_can_run_fixed_spsc_repeated_send_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "fixed-spsc",
                "--mode",
                "batch_repeated_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.FixedSpscQueue")
        self.assertEqual(records[0]["mode"], "batch_repeated_fixed_into_count_unchecked")

    def test_batch_benchmark_can_run_variable_queue_bytes_fixed_count_mode(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_from_bytes_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.Queue")
        self.assertEqual(records[0]["mode"], "batch_from_bytes_fixed_into_count_unchecked")

    def test_batch_benchmark_can_run_fixed_queue(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "fixed-queue",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.FixedQueue")
        self.assertEqual(records[0]["mode"], "batch_from_fixed_into_count_unchecked")

    def test_batch_benchmark_can_apply_queue_producer_claim_limit(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "queue",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--producer-claim-limit",
                "3",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.Queue")
        self.assertEqual(records[0]["producer_claim_limit"], 3)

    def test_batch_benchmark_can_apply_fixed_queue_producer_claim_limit(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "fixed-queue",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--producer-claim-limit",
                "3",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["queue"], "fast_multiprocessing.FixedQueue")
        self.assertEqual(records[0]["producer_claim_limit"], 3)

    def test_batch_benchmark_rejects_producer_claim_limit_for_spsc_queue(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--batch-size",
                "4",
                "--queue",
                "spsc",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--producer-claim-limit",
                "3",
                "--json-only",
            ],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("producer_claim_limit is only supported", completed.stderr)

    def test_batch_benchmark_uses_payload_sized_records_for_fixed_spsc(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacity",
                "8",
                "--slot-size",
                "16",
                "--batch-size",
                "4",
                "--queue",
                "fixed-spsc",
                "--mode",
                "batch_from_fixed_into_count_unchecked",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["slot_size"], 8)

    def test_fixed_spsc_sweep_outputs_json_records(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_fixed_spsc_sweep.py",
                "--messages",
                "16",
                "--payload-size",
                "8",
                "--capacities",
                "8,16",
                "--batch-sizes",
                "4,8",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertEqual(len(records), 4)
        self.assertEqual(
            {(record["capacity"], record["batch_size"]) for record in records},
            {(8, 4), (8, 8), (16, 4), (16, 8)},
        )
        for record in records:
            self.assertEqual(record["queue"], "fast_multiprocessing.FixedSpscQueue")
            self.assertEqual(record["mode"], "batch_from_bytes_fixed_into_count_unchecked")
            self.assertEqual(record["slot_size"], 8)
            self.assertGreater(record["messages_per_second"], 0.0)


if __name__ == "__main__":
    unittest.main()

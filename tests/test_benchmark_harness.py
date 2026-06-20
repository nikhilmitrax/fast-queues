import json
import subprocess
import sys
import time
import unittest

import benchmarks.bench_queues as bench


class BenchmarkHarnessTests(unittest.TestCase):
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
        for record in records:
            self.assertEqual(record["queue"], "fast_multiprocessing.Queue")
            self.assertGreater(record["messages_per_second"], 0.0)
            self.assertIn(record["fast_multiprocessing_build_profile"], {"debug", "release"})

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
                "batch_into_count",
                "batch_repeated_into_count",
                "batch_from_into_count",
                "batch_from_packed_into_count",
                "batch_from_fixed_into_count_unchecked",
                "batch_from_bytes_fixed_into_count_unchecked",
                "batch_repeated_fixed_into_count_unchecked",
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

    def test_batch_benchmark_rejects_fixed_bytes_mode_for_variable_queue(self) -> None:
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
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("is not supported", completed.stderr)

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
            self.assertEqual(record["mode"], "batch_from_fixed_into_count_unchecked")
            self.assertEqual(record["slot_size"], 8)
            self.assertGreater(record["messages_per_second"], 0.0)


if __name__ == "__main__":
    unittest.main()

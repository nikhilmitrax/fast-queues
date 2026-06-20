import json
import subprocess
import sys
import unittest


class BenchmarkHarnessTests(unittest.TestCase):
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
            "torch_version",
        }
        for record in records:
            self.assertTrue(required.issubset(record))
            self.assertGreaterEqual(record["latency_p50_us"], 0.0)
            self.assertGreaterEqual(record["latency_p99_us"], record["latency_p50_us"])
            self.assertGreaterEqual(record["roundtrip_p50_us"], 0.0)
            self.assertGreaterEqual(record["roundtrip_p99_us"], record["roundtrip_p50_us"])
            if record["torch_available"]:
                self.assertIsInstance(record["torch_version"], str)
                self.assertTrue(record["torch_version"])
            else:
                self.assertIsNone(record["torch_version"])


if __name__ == "__main__":
    unittest.main()

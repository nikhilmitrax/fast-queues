import importlib.util
import json
import multiprocessing as mp
import os
import subprocess
import sys
import unittest

import benchmarks._common as bench_common
import benchmarks.bench_batch as batch_bench
import benchmarks.bench_fixed_spsc_sweep as sweep_bench
import benchmarks.bench_get_into as get_into_bench
import benchmarks.bench_idle_cpu as idle_cpu_bench
import benchmarks.bench_payload_sweep as payload_sweep_bench
import benchmarks.bench_put_from as put_from_bench
import benchmarks.bench_queues as queues_bench
import benchmarks.bench_torch as torch_bench

_HAS_TORCH = importlib.util.find_spec("torch") is not None


class BenchmarkHarnessTests(unittest.TestCase):
    def test_bench_queues_cli_json_smoke(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "64",
                "--payload-size",
                "16",
                "--capacity",
                "64",
                "--slot-size",
                "16",
                "--topology",
                "spsc",
                "--include-object-queue",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        queue_names = {r["queue"] for r in records}
        self.assertTrue(
            {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.SpscQueue",
                "fast_multiprocessing.FixedQueue",
                "fast_multiprocessing.FixedSpscQueue",
                "fast_multiprocessing.ObjectQueue",
            }
            <= queue_names
        )
        for r in records:
            self.assertNotIn("latency_p50_us", r)
            self.assertNotIn("latency_p99_us", r)
            self.assertGreater(r["ns_per_message"], 0.0)
            self.assertGreater(r["gib_per_second"], 0.0)
            self.assertGreaterEqual(r["warmup_messages"], 0)
            self.assertLessEqual(r["roundtrip_p50_us"], r["roundtrip_p99_us"])
            self.assertLessEqual(r["roundtrip_p99_us"], r["roundtrip_p999_us"])
            self.assertLessEqual(r["parked_rtt_p50_us"], r["parked_rtt_p99_us"])
            self.assertLessEqual(r["parked_rtt_p99_us"], r["parked_rtt_p999_us"])

    def test_bench_queues_dict_payload_compares_object_queue_and_stdlib(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "32",
                "--payload-size",
                "64",
                "--capacity",
                "64",
                "--slot-size",
                "512",
                "--topology",
                "spsc",
                "--payload-kind",
                "dict",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        queue_names = {r["queue"] for r in records}
        self.assertTrue(
            {
                "fast_multiprocessing.ObjectQueue",
                "fast_multiprocessing.ObjectQueue (spsc=True)",
                "multiprocessing.Queue",
                "multiprocessing.SimpleQueue",
            }
            <= queue_names
        )
        self.assertNotIn("fast_multiprocessing.Queue", queue_names)
        for r in records:
            self.assertEqual(r["payload_kind"], "dict")
            self.assertGreater(r["messages_per_second"], 0.0)

    def test_bench_queues_oob_payload_compares_object_queue_and_stdlib(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "16",
                "--payload-size",
                "1024",
                "--capacity",
                "16",
                "--slot-size",
                "2048",
                "--topology",
                "spsc",
                "--payload-kind",
                "oob",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        queue_names = {r["queue"] for r in records}
        self.assertTrue(
            {
                "fast_multiprocessing.ObjectQueue",
                "fast_multiprocessing.ObjectQueue (spsc=True)",
                "multiprocessing.Queue",
                "multiprocessing.SimpleQueue",
            }
            <= queue_names
        )
        for r in records:
            self.assertEqual(r["payload_kind"], "oob")
            self.assertGreater(r["messages_per_second"], 0.0)
            self.assertLessEqual(r["roundtrip_p50_us"], r["roundtrip_p99_us"])

    @unittest.skipUnless("fork" in mp.get_all_start_methods(), "fork not available")
    def test_bench_queues_fork_start_method_smoke(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "32",
                "--payload-size",
                "16",
                "--capacity",
                "64",
                "--slot-size",
                "16",
                "--topology",
                "spsc",
                "--start-method",
                "fork",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        self.assertGreater(len(records), 0)
        for r in records:
            self.assertEqual(r["start_method"], "fork")
            self.assertGreater(r["messages_per_second"], 0.0)

    def test_bench_batch_all_modes_run_across_all_queues(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--messages",
                "64",
                "--payload-size",
                "16",
                "--capacity",
                "64",
                "--batch-size",
                "8",
                "--queue",
                "all",
                "--mode",
                "all",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        self.assertEqual(len(records), 4 * len(batch_bench.ALL_MODES))
        for r in records:
            self.assertGreater(r["messages_per_second"], 0.0)
            self.assertGreater(r["ns_per_message"], 0.0)
            self.assertGreater(r["gib_per_second"], 0.0)

    def test_min_duration_autorange_scales_messages(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_batch.py",
                "--queue",
                "fixed-spsc",
                "--mode",
                "packed",
                "--min-duration",
                "0.05",
                "--payload-size",
                "64",
                "--capacity",
                "256",
                "--batch-size",
                "64",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertGreaterEqual(record["seconds"], 0.05)
        self.assertGreater(record["messages"], 64)

    def test_bench_put_from_and_get_into_smoke(self) -> None:
        proc_put = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_put_from.py",
                "--messages",
                "32",
                "--payload-size",
                "64",
                "--capacity",
                "32",
                "--slot-size",
                "64",
                "--batch-size",
                "8",
                "--queue",
                "spsc",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        put_records = json.loads(proc_put.stdout)
        self.assertIn("claim_put", {r["send_mode"] for r in put_records})
        self.assertIn("buffer", {r["send_mode"] for r in put_records})

        proc_get = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_get_into.py",
                "--messages",
                "32",
                "--payload-size",
                "64",
                "--capacity",
                "32",
                "--slot-size",
                "64",
                "--queue",
                "fixed-spsc",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        get_records = json.loads(proc_get.stdout)
        self.assertEqual(
            {r["receive_mode"] for r in get_records},
            {"bytes", "get_into", "get_into_memoryview", "claim_get"},
        )

    def test_bench_payload_sweep_smoke(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_payload_sweep.py",
                "--messages",
                "16",
                "--payload-sizes",
                "64,1024",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        self.assertEqual(len(records), 10)
        by_size = {sz: [r for r in records if r["payload_size"] == sz] for sz in (64, 1024)}
        for sz in (64, 1024):
            pairs = {(r["queue"], r["mode"]) for r in by_size[sz]}
            self.assertEqual(
                pairs,
                {
                    ("multiprocessing.Queue", "bytes_copy"),
                    ("multiprocessing.SimpleQueue", "bytes_copy"),
                    ("fast_multiprocessing.FixedSpscQueue", "bytes_copy"),
                    ("fast_multiprocessing.FixedSpscQueue", "reusable_buffer"),
                    ("fast_multiprocessing.FixedSpscQueue", "zero_copy_claim"),
                },
            )
            for r in by_size[sz]:
                self.assertGreater(r["messages_per_second"], 0.0)
                self.assertGreater(r["gib_per_second"], 0.0)

    def test_bench_idle_cpu_smoke(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_idle_cpu.py",
                "--duration",
                "0.15",
                "--timeout",
                "0.05",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        queues = {r["queue"] for r in records}
        self.assertTrue(
            {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.FixedQueue",
                "fast_multiprocessing.SpscQueue",
                "fast_multiprocessing.FixedSpscQueue",
                "fast_multiprocessing.ObjectQueue (spsc=True)",
                "multiprocessing.Queue",
            }
            <= queues
        )
        for r in records:
            self.assertGreaterEqual(r["cpu_percent_of_one_core"], 0.0)

    def test_summary_and_percentiles(self) -> None:
        summary = bench_common.summarize_series([10.0, 20.0, 30.0, 40.0, 50.0])
        self.assertAlmostEqual(summary["median"], 30.0)
        self.assertAlmostEqual(summary["q25"], 20.0)
        self.assertAlmostEqual(summary["q75"], 40.0)
        self.assertAlmostEqual(summary["iqr"], 20.0)
        self.assertAlmostEqual(summary["min"], 10.0)
        self.assertAlmostEqual(summary["max"], 50.0)
        self.assertAlmostEqual(summary["mean"], 30.0)

        p50, p99, p999 = bench_common.compute_latency_percentiles([float(i) for i in range(1001)])
        self.assertAlmostEqual(p50, 500.0)
        self.assertAlmostEqual(p99, 990.0)
        self.assertAlmostEqual(p999, 999.0)

    def test_pin_cpus_validation(self) -> None:
        self.assertIsNone(bench_common.parse_pin_cpus(None))
        if hasattr(os, "sched_setaffinity"):
            cpus = bench_common.parse_pin_cpus("auto")
            self.assertIsNotNone(cpus)
            assert cpus is not None
            self.assertGreater(len(cpus), 0)
        else:
            with self.assertRaises(ValueError):
                bench_common.parse_pin_cpus("0,1")

    def test_bench_fixed_spsc_sweep_validation_and_smoke(self) -> None:
        with self.assertRaises(ValueError):
            sweep_bench._parse_int_list("0,4", "capacities")
        with self.assertRaises(ValueError):
            sweep_bench._parse_modes("nonexistent_mode")
        self.assertEqual(sweep_bench._parse_modes("all"), list(sweep_bench.SWEEP_MODES))
        self.assertIsNotNone(queues_bench)
        self.assertIsNotNone(put_from_bench)
        self.assertIsNotNone(get_into_bench)
        self.assertIsNotNone(payload_sweep_bench)
        self.assertIsNotNone(idle_cpu_bench)
        self.assertIsNotNone(torch_bench)

    def test_bench_torch_validation_helpers(self) -> None:
        self.assertEqual(torch_bench._parse_payload_sizes("64, 4096 , 65536"), [64, 4096, 65536])
        with self.assertRaises(ValueError):
            torch_bench._parse_payload_sizes("")
        with self.assertRaises(ValueError):
            torch_bench._parse_payload_sizes("0,64")
        self.assertEqual(torch_bench._capacity_for_payload(64), 1024)
        self.assertEqual(torch_bench._capacity_for_payload(4096), 512)
        self.assertEqual(torch_bench._capacity_for_payload(65_536), 128)
        self.assertEqual(torch_bench._capacity_for_payload(1_048_576), 32)
        entries = torch_bench._queue_entries(
            torch_queue_cls=object,
            workload="fresh",
            topology="spsc",
            capacity=16,
            payload_size=64,
        )
        names = [name for name, _, _, _ in entries]
        self.assertIn("fast_multiprocessing.TorchQueue (shared)", names)
        self.assertIn("fast_multiprocessing.TorchQueue (inline, spsc=True)", names)
        self.assertIn("fast_multiprocessing.TorchQueue (auto, spsc=True)", names)
        self.assertIn("torch.multiprocessing.Queue", names)

    def test_bench_torch_and_tensor_queues_require_torch_cleanly(self) -> None:
        for script, argv in (
            (
                "benchmarks/bench_queues.py",
                [
                    "benchmarks/bench_queues.py",
                    "--payload-kind",
                    "tensor_shared",
                    "--json-only",
                ],
            ),
            (
                "benchmarks/bench_torch.py",
                ["benchmarks/bench_torch.py", "--json-only"],
            ),
        ):
            code = (
                "import runpy, sys\n"
                "sys.modules['torch'] = None\n"
                "sys.modules['torch.multiprocessing'] = None\n"
                f"sys.argv = {argv!r}\n"
                f"runpy.run_path({script!r}, run_name='__main__')\n"
            )
            proc = subprocess.run(
                [sys.executable, "-c", code],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            combined = proc.stdout + proc.stderr
            self.assertIn("PyTorch", combined)

    @unittest.skipUnless(_HAS_TORCH, "requires optional torch package")
    def test_bench_queues_tensor_payload_smoke(self) -> None:
        for kind in ("tensor_shared", "tensor_fresh"):
            proc = subprocess.run(
                [
                    sys.executable,
                    "benchmarks/bench_queues.py",
                    "--payload-kind",
                    kind,
                    "--messages",
                    "8",
                    "--payload-size",
                    "64",
                    "--capacity",
                    "16",
                    "--slot-size",
                    "1024",
                    "--topology",
                    "spsc",
                    "--json-only",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            records = json.loads(proc.stdout)
            queue_names = {r["queue"] for r in records}
            self.assertIn("torch.multiprocessing.Queue", queue_names)
            self.assertIn("fast_multiprocessing.TorchQueue (shared)", queue_names)
            for r in records:
                self.assertEqual(r["payload_kind"], kind)
                self.assertGreater(r["messages_per_second"], 0.0)
                self.assertLessEqual(r["roundtrip_p50_us"], r["roundtrip_p99_us"])

    @unittest.skipUnless(_HAS_TORCH, "requires optional torch package")
    def test_bench_torch_cli_json_smoke(self) -> None:
        proc = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_torch.py",
                "--workload",
                "all",
                "--payload-sizes",
                "64",
                "--messages",
                "8",
                "--warmup-messages",
                "2",
                "--roundtrip-messages",
                "4",
                "--parked-roundtrip-messages",
                "2",
                "--parked-idle-us",
                "50",
                "--capacity",
                "16",
                "--topology",
                "spsc",
                "--json-only",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        records = json.loads(proc.stdout)
        workloads = {r["workload"] for r in records}
        self.assertEqual(workloads, {"shared", "fresh", "batch_dict"})
        queues = {r["queue"] for r in records}
        self.assertIn("fast_multiprocessing.TorchQueue (shared)", queues)
        self.assertIn("fast_multiprocessing.TorchQueue (inline, spsc=True)", queues)
        self.assertIn("torch.multiprocessing.Queue", queues)
        for r in records:
            self.assertGreater(r["messages_per_second"], 0.0)
            self.assertLessEqual(r["roundtrip_p50_us"], r["roundtrip_p99_us"])


if __name__ == "__main__":
    unittest.main()

"""Synthetic fixture tests. No Java process, Docker service or network is needed."""

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from experiment import load_settings, prepare_sessions, server_command
from experiment_runtime import Child, ExperimentError, remaining
from results import aggregate, distribution, summarize


class ResultTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        for name in ("raw", "camera", "metrics"):
            (self.path / name).mkdir()
        self.sid = "f31a08dd-27aa-4d22-8a4d-8656db3c1234"
        self.sha = "a" * 64
        cfg = load_settings("0", ["smoke"], {"fps": 1, "duration_ms": 1000, "samples": 1})[0][1]
        self.json("config.json", {"run_id": "fixture", "case": "smoke", "settings": cfg,
                                  "jars_sha256": {"server": "fixture"}})
        self.json("assignments.json", [{"camera_index": 0, "camera_slot": 0, "session_id": self.sid,
                                       "group": "normal", "status": 201, "response": {}}])
        self.json("execution.json", {"error": None, "residual_jpegs": [], "processes_alive": []})
        self.rows("camera/dataset.csv", [{"index": 0, "sha256": self.sha, "jpeg_bytes": 23}])
        self.rows(f"camera/{self.sid}.csv", [{
            "sequence": 1, "sha256": self.sha, "jpeg_bytes": 23, "attempts": 1, "capture_duration_ns": 10**9,
            "outcome": "SUCCEEDED", "camera_ack_ns": 300, "interval_deviation_ns": -1,
        }])
        self.server = {
            "session": {"sessionId": self.sid, "sessionClass": "normal", "state": "COMPLETE", "analysisState": "COMPLETE",
                        "captureState": "COMPLETE", "transmissionState": "COMPLETE", "targetFrames": 1,
                        "receivedFrames": 1, "succeededFrames": 1, "failedFrames": 0, "actualGeneratedFrames": 1,
                        "outOfOrderFrames": 0, "firstReceptionTickNanos": 0, "terminalTickNanos": 1000,
                        "sessionElapsedNanos": 1100, "closingDelayNanos": 100, "captureToAnalysisNanos": 200},
            "frames": [{"metadata": {"sessionId": self.sid, "sequence": 1, "sha256": self.sha, "size": 23},
                        "state": "SUCCEEDED", "serverElapsedNanos": 300}],
            "missingSequences": [], "pendingSequences": [], "failedSequences": [], "outOfOrderSequences": [],
        }
        self.vision = {"sessionId": self.sid, "attempts": 1, "processedFrames": 1, "activeAttempts": 0,
                       "frames": [{"sequence": 1, "attempts": 1, "analysisAttempts": 1, "successfulAttempts": 1,
                                   "lastSha256": self.sha, "appliedDelayMs": 20, "outcomes": {"SUCCEEDED": 1}}]}
        self.json("raw/mock.json", {"status": 200, "body": {"requests": 1, "rejectedBeforeLedger": 0,
                                                          "extraSession": None, "baseDelayMs": 20}})
        before = dict(heap_bytes=40, gc_count=5, gc_seconds=0.5, cpu_fraction=.2, ack_lost=0,
                      spool_deleted=0, spooled=0, saturated=0, spool_delete_failures=0, frame_requests=0,
                      vision_http_attempts=0, vision_http_failures=0, vision_retries=0, http_requests=0, http_failures=0,
                      processing=dict(queuedFrames=0, queueHighWater=0, queueBytes=0,
                                      queueBytesHighWater=0, diskBytes=0))
        after = before | {"frame_requests": 1, "vision_http_attempts": 1, "heap_bytes": 52}
        (self.path / "metrics/samples.jsonl").write_text(json.dumps(before) + "\n" + json.dumps(after) + "\n")

    def json(self, name, value):
        (self.path / name).write_text(json.dumps(value))

    def rows(self, name, rows):
        with (self.path / name).open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=rows[0])
            writer.writeheader()
            writer.writerows(rows)

    def summarize(self):
        self.json(f"raw/{self.sid}.server.json", {"status": 200, "body": self.server})
        self.json(f"raw/{self.sid}.vision.json", {"status": 200, "body": self.vision})
        return summarize(self.path)

    def test_join_serializes_raw_and_derived_outputs(self):
        summary = self.summarize()
        self.assertTrue(summary["validation_passed"])
        self.assertEqual(summary["classification"], "complete")
        self.assertEqual(summary["jpeg_read_mode"], "BASELINE")
        self.assertEqual(summary["latency"]["normal"]["server_elapsed_ns"]["p95"], 300)
        self.assertEqual(summary["latency"]["delayed"]["server_elapsed_ns"]["n"], 0)
        self.assertEqual(summary["peak_heap_bytes_sampled"], 52)
        for filename in ["frames.csv", "sessions.csv", "summary.json", "validation.json"]:
            self.assertTrue((self.path / filename).is_file())

    def test_invalid_checksums_duplicate_analysis_and_leftover_are_visible(self):
        self.vision["frames"][0].update(lastSha256="bad", successfulAttempts=2)
        self.json("execution.json", {"safety_reason": "HEAP_LIMIT", "residual_jpegs": ["session-owned/frame.jpg"]})
        self.assertEqual(self.summarize()["classification"], "aborted")
        issues = json.loads((self.path / "validation.json").read_text())["issues"]
        self.assertTrue({"VISION_CHECKSUM", "DUPLICATE_LOGICAL_ANALYSIS", "RESIDUAL_JPEG", "SAFETY_ABORTED"}
                        <= {issue["code"] for issue in issues})
        self.assertEqual(next(issue["sequence"] for issue in issues if issue["code"] == "VISION_CHECKSUM"), 1)

    def test_pooled_p95_and_abort_exclusion(self):
        result = self.summarize()
        with tempfile.TemporaryDirectory() as td:
            more = Path(td)
            for name in ("config.json", "sessions.csv"):
                (more / name).write_bytes((self.path / name).read_bytes())
            with (more / "frames.csv").open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=["group", "server_elapsed_ns"])
                writer.writeheader()
                writer.writerows([{"group": "normal", "server_elapsed_ns": 10}] * 20)
            combined = aggregate([(self.path, result), (more, result | {"run_id": "second"}),
                                  (self.path, result | {"run_id": "abort", "classification": "aborted"})])
            self.assertEqual(combined["results"][0]["latency"]["normal"]["server_elapsed_ns"]["p95"], 10)
            self.assertNotIn("latency", combined["results"][1])

    def test_summary_records_the_configured_jpeg_read_mode(self):
        config = json.loads((self.path / "config.json").read_text())
        config["settings"]["jpeg_read_mode"] = "OPTIMIZED"
        self.json("config.json", config)
        self.assertEqual(self.summarize()["jpeg_read_mode"], "OPTIMIZED")

        del config["settings"]["jpeg_read_mode"]
        self.json("config.json", config)
        self.assertEqual(self.summarize()["jpeg_read_mode"], "BASELINE")

    def test_nearest_rank_and_population_stddev(self):
        stats = distribution([4, 1, 3, 2])
        self.assertEqual(stats["median"], 2.5)
        self.assertEqual(stats["p95"], 4)
        self.assertAlmostEqual(stats["stddev"], 1.11803398875)


class RunnerTests(unittest.TestCase):
    def test_scenario_one_jpeg_comparison_only_changes_read_mode(self):
        configs = ROOT / "experiments" / "scenarios"
        common = json.loads((configs / "jpeg-read-150ms-profiled.json").read_text())
        baseline = json.loads((configs / "jpeg-read-baseline.json").read_text())
        optimized = json.loads((configs / "jpeg-read-optimized.json").read_text())
        default = load_settings("1", ["bounded"], common)[0][1]
        first = load_settings("1", ["bounded"], common | baseline)[0][1]
        second = load_settings("1", ["bounded"], common | optimized)[0][1]
        self.assertEqual(default, first)
        self.assertEqual(second, first | {"jpeg_read_mode": "OPTIMIZED"})
        self.assertEqual(first["camera_senders"], 16)
        self.assertEqual(first["vision_delay_ms"], 150)
        self.assertTrue(first["profile"])
        self.assertIn("--lab.capture.jpeg-read-mode=BASELINE", server_command(first, Path("spool")))
        self.assertIn("--lab.capture.jpeg-read-mode=OPTIMIZED", server_command(second, Path("spool")))

    def test_configuration_rejects_inconsistent_and_unknown_values(self):
        with self.assertRaisesRegex(ValueError, "Unknown config"):
            load_settings("0", ["smoke"], {"unnamed": True})
        with self.assertRaisesRegex(ValueError, "zero start interval"):
            load_settings("3", ["fair"], {"start_interval_ms": 5})
        with self.assertRaisesRegex(ValueError, "supported"):
            load_settings("0", ["smoke"], {"sessions": 33})
        with self.assertRaisesRegex(ValueError, "jpeg_read_mode"):
            load_settings("1", ["bounded"], {"jpeg_read_mode": "FAST"})

    def test_assignments_preserve_partial_state_and_received_camera_slot(self):
        with tempfile.TemporaryDirectory() as td:
            artifact = Path(td) / "assignments.json"
            assigned = []
            cfg = load_settings("3", ["fair"], {})[0][1]
            with patch("experiment.json_endpoint", side_effect=[(503, {"code": "ADMISSION_QUEUE"}),
                    (201, {"sessionId": "new"}), OSError("unexpected failure")]), patch("experiment.remaining", return_value=1):
                with self.assertRaises(OSError):
                    prepare_sessions(cfg, 3, False, 0, assigned, artifact)
            observed = json.loads(artifact.read_text())
            self.assertEqual(observed[0]["group"], "delayed")
            self.assertIsNone(observed[0]["camera_slot"])
            self.assertEqual(observed[1]["camera_slot"], 0)

    def test_deadline_and_owned_process_termination(self):
        with patch("experiment_runtime.time.monotonic", return_value=5):
            with self.assertRaisesRegex(ExperimentError, "TIME_LIMIT"):
                remaining(4)
        child = Child.__new__(Child)
        child.process = Mock(pid=123)
        child.process.poll.side_effect = [None, None, 0]
        child.process.returncode = 0
        child.reader = Mock()
        child.record = {}
        with patch("experiment_runtime.os.killpg") as kill:
            child.stop()
            kill.assert_called_once()
            self.assertEqual(kill.call_args.args[0], 123)
        self.assertEqual(child.record["exit_code"], 0)


if __name__ == "__main__":
    unittest.main()

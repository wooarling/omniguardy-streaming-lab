"""Join retained artifacts, validate correctness, and compute statistics without dependencies."""

import argparse
import csv
import hashlib
import json
import math
import statistics
from array import array
from collections import defaultdict
from pathlib import Path


TERMINAL = {"COMPLETE", "INCOMPLETE"}
HEALTHY = {"complete", "ack-loss", "response-loss", "duplicate", "reorder", "conflict", "admission", "spool-cleanup"}
INTENTIONAL = {"ack-loss", "response-loss", "duplicate", "reorder", "conflict", "admission",
               "http-5xx", "timeout", "missing", "saturation", "spool-limit", "spool-cleanup"}
TIMINGS = ("queue_wait_ns", "vision_elapsed_ns", "server_elapsed_ns", "camera_ack_ns",
           "session_elapsed_ns", "closing_delay_ns", "capture_to_analysis_ns")
FRAME_COLUMNS = (
    "session_id", "group", "sequence", "camera_sha256", "server_sha256", "mock_sha256", "jpeg_bytes",
    "generated_at", "received_at", "queued_at", "dequeued_at", "analysis_started_at", "analysis_completed_at",
    "capture_offset_ns", "interval_deviation_ns", "camera_queue_depth", "camera_queue_wait_ns",
    "camera_request_ns", "camera_ack_ns", "camera_outcome", "camera_status", "camera_http_attempts",
    "probe_status", "probe_sha256", "server_state", "server_failure", "queue_medium",
    "queue_wait_ns", "vision_elapsed_ns", "server_elapsed_ns", "mock_attempts", "mock_analysis_attempts",
    "mock_successes", "mock_delay_ms", "mock_elapsed_ns", "mock_outcomes",
)
SESSION_COLUMNS = (
    "session_id", "group", "admission_status", "admission_reason", "target", "camera_generated",
    "actual_generated", "generated_fps", "camera_buffer_dropped", "camera_transfer_errors", "camera_http_attempts",
    "camera_retries", "mock_http_attempts", "server_received", "server_succeeded", "server_failed",
    "duplicate_requests", "checksum_conflicts", "out_of_order", "state", "capture_state", "transmission_state",
    "analysis_state", "created_at", "capture_started_at", "capture_completed_at", "transmission_completed_at",
    "analysis_completed_at", "terminal_at", "session_elapsed_ns", "closing_delay_ns", "capture_to_analysis_ns",
    "first_reception_tick_ns", "terminal_tick_ns", "missing_sequences", "pending_sequences", "failed_sequences",
)


def read_json(path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else default


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def iter_csv(path):
    if not path.is_file():
        return
    with path.open(newline="", encoding="utf-8") as stream:
        yield from csv.DictReader(stream)


def read_csv(path):
    return list(iter_csv(path))


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def integer(row, key, default=None):
    value = row.get(key)
    return default if value in (None, "") else int(value)


def distribution(values):
    sample = sorted(values)
    if not sample:
        return {"n": 0, "mean": None, "median": None, "p95": None, "p99": None,
                "min": None, "max": None, "stddev": None}
    return {"n": len(sample), "mean": statistics.fmean(sample), "median": statistics.median(sample),
            "p95": sample[math.ceil(len(sample) * .95) - 1], "p99": sample[math.ceil(len(sample) * .99) - 1],
            "min": sample[0], "max": sample[-1], "stddev": statistics.pstdev(sample)}


def fraction(n, denominator):
    return n / denominator if denominator else None


def read_samples(run):
    path = run / "metrics" / "samples.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()] if path.is_file() else []


def delta(samples, key):
    return max(0, samples[-1][key] - samples[0][key]) if len(samples) > 1 else None


class Validator:
    def __init__(self, path, config, assignments, execution, samples):
        self.path, self.c, self.assignments = path, config, assignments
        self.execution, self.samples = execution, samples
        self.issues = []
        self.frames = []
        self.sessions = []
        self.dataset_path = path / "camera" / "dataset.csv"
        self.dataset = {}

    def issue(self, code, sid=None, seq=None, detail=None):
        self.issues.append({"code": code, "session_id": sid, "sequence": seq, "detail": detail})

    def index(self, rows, key, code, sid):
        result = {}
        for row in rows:
            seq = key(row)
            if not isinstance(seq, int) or seq < 1:
                self.issue("INVALID_SEQUENCE", sid, seq)
            elif seq in result:
                self.issue(code, sid, seq)
            else:
                result[seq] = row
        return result

    def run(self):
        if self.execution.get("error"):
            self.issue("RUN_ERROR", detail=self.execution["error"])
        if self.execution.get("safety_reason"):
            self.issue("SAFETY_ABORTED", detail=self.execution["safety_reason"])
        if self.execution.get("processes_alive"):
            self.issue("PROCESS_STILL_RUNNING", detail=self.execution["processes_alive"])
        if self.execution.get("residual_jpegs"):
            self.issue("RESIDUAL_JPEG", detail=self.execution["residual_jpegs"])
        self.dataset = self.index(read_csv(self.dataset_path),
                                  lambda row: integer(row, "index", -2) + 1, "DATASET_DUPLICATE", None)
        if sorted(self.dataset) != list(range(1, self.c["samples"] + 1)):
            self.issue("DATASET_MANIFEST_MISSING_OR_INVALID")
        if not self.samples:
            self.issue("METRICS_MISSING")
        if self.c["profile"] and not (self.path / "profiling" / "streaming.jfr").is_file():
            self.issue("PROFILING_CAPTURE_MISSING")
        if not self.assignments:
            self.issue("ASSIGNMENTS_MISSING")
        seen = set()
        rejected = 0
        valid_admission = {"ADMISSION_ACTIVE_SESSIONS", "ADMISSION_QUEUE", "ADMISSION_DISK", "ADMISSION_HEAP"}
        for assignment in self.assignments:
            sid = assignment["session_id"]
            if not sid:
                rejected += 1
                reason = assignment["response"].get("code")
                self.sessions.append({"group": assignment["group"], "admission_status": assignment["status"],
                                      "admission_reason": reason})
                if assignment["status"] != 503 or reason not in valid_admission or self.c["expected"] != "admission":
                    self.issue("UNEXPECTED_ADMISSION", detail=assignment)
                continue
            if assignment["status"] != 201:
                self.issue("UNEXPECTED_CREATE_STATUS", sid, detail=assignment["status"])
            if sid in seen:
                self.issue("DUPLICATE_SESSION_ID", sid)
                continue
            seen.add(sid)
            self.check_session(assignment)
        if self.c["expected"] == "admission" and not rejected:
            self.issue("ADMISSION_REJECTION_NOT_OBSERVED")
        self.cross_check_counters()
        return not self.issues

    def check_session(self, assignment):
        sid, group = assignment["session_id"], assignment["group"]
        camera_path = self.path / "camera" / f"{sid}.csv"
        camera = self.index(read_csv(camera_path), lambda r: integer(r, "sequence"), "CAMERA_DUPLICATE", sid)
        server = read_json(self.path / "raw" / f"{sid}.server.json", {}).get("body") or {}
        vision_doc = read_json(self.path / "raw" / f"{sid}.vision.json", {})
        vision = vision_doc.get("body") or {}
        snap = server.get("session", {})
        if not camera_path.exists():
            self.issue("CAMERA_CSV_MISSING", sid)
        if snap.get("sessionId") != sid or snap.get("sessionClass") != group:
            self.issue("SERVER_SESSION_MAPPING", sid)
        if not vision_doc or vision_doc.get("status") not in {200, 404} or vision and vision.get("sessionId") != sid:
            self.issue("VISION_SESSION_MAPPING", sid)
        sr = self.index(server.get("frames", []), lambda r: r["metadata"]["sequence"], "SERVER_DUPLICATE", sid)
        vr = self.index(vision.get("frames", []), lambda r: r["sequence"], "VISION_DUPLICATE", sid)
        actual = snap.get("actualGeneratedFrames")
        target = (self.c["fps"] * self.c["duration_ms"] + 999) // 1000
        sequence_range = set(range(1, len(camera) + 1))
        if (set(camera) != sequence_range or actual != len(camera)
                or snap.get("targetFrames") != target or set(sr) - sequence_range or set(vr) - sequence_range):
            self.issue("SEQUENCE_OR_COUNT_MISMATCH", sid,
                       detail={"target": target, "reported_actual": actual, "camera_rows": len(camera)})
        if len(camera) < math.ceil(target * self.c["min_generated_fraction"]):
            self.issue("GENERATOR_BELOW_MINIMUM", sid, detail={"generated": len(camera), "target": target})
        missing = sorted(sequence_range - sr.keys())
        failed = sorted(seq for seq, record in sr.items() if record.get("state") == "FAILED")
        pending = sorted(seq for seq, record in sr.items() if record.get("state") in {"RECEIVED", "QUEUED", "PROCESSING"})
        successes = sum(record.get("state") == "SUCCEEDED" for record in sr.values())
        if (missing != server.get("missingSequences") or failed != server.get("failedSequences")
                or pending != server.get("pendingSequences") or len(sr) != snap.get("receivedFrames")
                or successes != snap.get("succeededFrames") or len(failed) != snap.get("failedFrames")
                or len(set(server.get("outOfOrderSequences", []))) != snap.get("outOfOrderFrames")
                or set(server.get("outOfOrderSequences", [])) - sr.keys()):
            self.issue("SERVER_RESULT_ACCOUNTING", sid)
        should_complete = actual is not None and actual == len(camera) == successes and not missing and not failed and not pending
        if ((snap.get("state") == "COMPLETE") != should_complete or snap.get("state") not in TERMINAL
                or snap.get("transmissionState") != "COMPLETE" or snap.get("captureState") != "COMPLETE"
                or snap.get("analysisState") != ("COMPLETE" if should_complete else "INCOMPLETE")):
            self.issue("INVALID_TERMINAL_STATE", sid, detail=snap.get("state"))
        if self.c["expected"] in HEALTHY and not should_complete:
            self.issue("EXPECTED_COMPLETE", sid, detail={"missing": missing, "failed": failed})
        if vision and (vision.get("activeAttempts") != 0 or vision.get("attempts") != sum(v["attempts"] for v in vr.values())
                       or vision.get("processedFrames") != sum(v["successfulAttempts"] > 0 for v in vr.values())):
            self.issue("VISION_RESULT_ACCOUNTING", sid)
        delays = []
        for seq in sorted(camera.keys() | sr.keys() | vr.keys()):
            camera_frame = camera.get(seq, {})
            sample = self.dataset.get((assignment.get("camera_slot", assignment["camera_index"]) + seq - 1)
                                      % self.c["samples"] + 1, {})
            if camera_frame and (camera_frame.get("sha256") != sample.get("sha256")
                                 or camera_frame.get("jpeg_bytes") != sample.get("jpeg_bytes")):
                self.issue("DATASET_FRAME_MISMATCH", sid, seq)
            row = self.join_frame(sid, group, seq, camera_frame, sr.get(seq, {}), vr.get(seq, {}))
            if row["mock_delay_ms"] is not None:
                delays.append(row["mock_delay_ms"])
            self.frames.append(row)
        if self.c["extra_delay_ms"] and not delays:
            self.issue("DELAY_APPLICATION_NOT_OBSERVED", sid)
        self.check_expected(sid, camera, sr, vr, snap, missing, failed, server)
        duration = max((integer(row, "capture_duration_ns", 0) for row in camera.values()), default=0)
        attempts = sum(integer(row, "attempts", 0) for row in camera.values())
        self.sessions.append({
            "session_id": sid, "group": group, "admission_status": assignment["status"], "target": target,
            "camera_generated": len(camera), "actual_generated": actual, "generated_fps": fraction(len(camera), duration / 1e9),
            "camera_buffer_dropped": sum(r.get("outcome") == "BUFFER_DROPPED" for r in camera.values()),
            "camera_transfer_errors": sum(r.get("outcome") not in {"ACCEPTED", "SUCCEEDED", "PROBE_OMITTED", "BUFFER_DROPPED"}
                                          for r in camera.values()),
            "camera_http_attempts": attempts + sum(bool(integer(r, "probe_status", 0)) for r in camera.values()),
            "camera_retries": sum(max(0, integer(r, "attempts", 0) - 1) for r in camera.values()),
            "mock_http_attempts": vision.get("attempts", 0), "server_received": len(sr),
            "server_succeeded": successes, "server_failed": len(failed),
            "duplicate_requests": snap.get("duplicateRequests"), "checksum_conflicts": snap.get("checksumConflicts"),
            "out_of_order": snap.get("outOfOrderFrames"), "state": snap.get("state"),
            "capture_state": snap.get("captureState"), "transmission_state": snap.get("transmissionState"),
            "analysis_state": snap.get("analysisState"), "created_at": snap.get("createdAt"),
            "capture_started_at": snap.get("captureStartedAt"), "capture_completed_at": snap.get("captureCompletedAt"),
            "transmission_completed_at": snap.get("transmissionCompletedAt"), "analysis_completed_at": snap.get("analysisCompletedAt"),
            "terminal_at": snap.get("terminalAt"), "session_elapsed_ns": snap.get("sessionElapsedNanos"),
            "closing_delay_ns": snap.get("closingDelayNanos"), "capture_to_analysis_ns": snap.get("captureToAnalysisNanos"),
            "first_reception_tick_ns": snap.get("firstReceptionTickNanos"), "terminal_tick_ns": snap.get("terminalTickNanos"),
            "missing_sequences": json.dumps(missing), "pending_sequences": json.dumps(pending),
            "failed_sequences": json.dumps(failed),
        })

    def join_frame(self, sid, group, seq, camera, server, vision):
        cm, sm, vm = camera.get("sha256"), server.get("metadata", {}), vision.get("lastSha256")
        status = server.get("state")
        if camera and (not cm or len(cm) != 64 or integer(camera, "jpeg_bytes", 0) < 4):
            self.issue("CAMERA_METADATA_INVALID", sid, seq)
        if server and (sm.get("sessionId") != sid or sm.get("sha256") != cm or sm.get("size") != integer(camera, "jpeg_bytes")):
            self.issue("SERVER_CHECKSUM_OR_SIZE", sid, seq)
        if vision and (vm != cm or not server):
            self.issue("VISION_CHECKSUM", sid, seq)
        if status == "SUCCEEDED" and vision.get("successfulAttempts") != 1:
            self.issue("VISION_SUCCESS_COUNT", sid, seq, vision.get("successfulAttempts"))
        if vision.get("successfulAttempts", 0) > 1:
            self.issue("DUPLICATE_LOGICAL_ANALYSIS", sid, seq)
        if vision:
            counts = vision.get("outcomes", {})
            if (sum(counts.values()) != vision.get("attempts")
                    or vision.get("analysisAttempts", 0) > vision["attempts"]
                    or vision.get("successfulAttempts", 0) > vision.get("analysisAttempts", 0)):
                self.issue("VISION_ATTEMPT_COUNT", sid, seq)
            delay = vision.get("appliedDelayMs")
            if delay is not None:
                expected = self.c["vision_delay_ms"] + (self.c["extra_delay_ms"] if group == "delayed" else 0)
                if self.c["fault"] == "timeout" and self.c["fault_sequence"] in (0, seq):
                    expected += self.c["fault_delay_ms"]
                if delay != expected:
                    self.issue("WRONG_VISION_DELAY", sid, seq, {"expected": expected, "actual": delay})
        if camera.get("outcome") in {"TIMEOUT", "TRANSPORT_ERROR", "INTERRUPTED", "ACK_LOST", "ACK_PENDING", "PROBE_WAITING"}:
            self.issue("CAMERA_TRANSPORT_OR_SCHEDULING", sid, seq, camera.get("outcome"))
        if camera.get("outcome") == "BUFFER_DROPPED" and (
                self.c["expected"] not in {"load", "saturation", "spool-limit", "admission"}
                or not (delta(self.samples, "saturated") or 0)):
            self.issue("UNATTRIBUTED_CAMERA_BUFFER_OVERFLOW", sid, seq)
        if (status == "FAILED" and vision.get("successfulAttempts", 0)
                and "TIMEOUT" not in str(server.get("failure")) and "UNCERTAIN" not in str(server.get("failure"))
                and "IO_ERROR" not in str(server.get("failure")) and "INTERRUPTED" not in str(server.get("failure"))):
            self.issue("FAILED_FRAME_WITH_SUCCESSFUL_VISION", sid, seq, server.get("failure"))
        if not server and camera and camera.get("outcome") not in {"BUFFER_DROPPED", "PROBE_OMITTED",
                "TIMEOUT", "TRANSPORT_ERROR", "INTERRUPTED", "ACK_LOST", "ACK_PENDING", "PROBE_WAITING"}:
            self.issue("MISSING_RESERVED_FRAME", sid, seq, camera.get("outcome"))
        return {
            "session_id": sid, "group": group, "sequence": seq, "camera_sha256": cm, "server_sha256": sm.get("sha256"),
            "mock_sha256": vm, "jpeg_bytes": integer(camera, "jpeg_bytes"), "generated_at": camera.get("generated_at"),
            "received_at": server.get("receivedAt"), "queued_at": server.get("queuedAt"), "dequeued_at": server.get("dequeuedAt"),
            "analysis_started_at": server.get("analysisStartedAt"), "analysis_completed_at": server.get("analysisCompletedAt"),
            "capture_offset_ns": integer(camera, "capture_offset_ns"), "interval_deviation_ns": integer(camera, "interval_deviation_ns"),
            "camera_queue_depth": integer(camera, "queue_depth_sample"), "camera_queue_wait_ns": integer(camera, "queue_wait_ns"),
            "camera_request_ns": integer(camera, "request_ns"), "camera_ack_ns": integer(camera, "camera_ack_ns"),
            "camera_outcome": camera.get("outcome"), "camera_status": integer(camera, "http_status"),
            "camera_http_attempts": integer(camera, "attempts"), "probe_status": integer(camera, "probe_status"),
            "probe_sha256": camera.get("probe_sha256"), "server_state": status, "server_failure": server.get("failure"),
            "queue_medium": server.get("queueMedium"), "queue_wait_ns": server.get("queueWaitNanos"),
            "vision_elapsed_ns": server.get("visionElapsedNanos"), "server_elapsed_ns": server.get("serverElapsedNanos"),
            "mock_attempts": vision.get("attempts"), "mock_analysis_attempts": vision.get("analysisAttempts"),
            "mock_successes": vision.get("successfulAttempts"), "mock_delay_ms": vision.get("appliedDelayMs"),
            "mock_elapsed_ns": vision.get("analysisElapsedNanos"), "mock_outcomes": json.dumps(vision.get("outcomes", {})),
        }

    def check_expected(self, sid, camera, server, vision, snapshot, missing, failed, raw):
        expected = self.c["expected"]
        seq = self.c["fault_sequence"]
        focus = set(camera) if seq == 0 else {seq}
        if expected == "ack-loss" and not (
                (delta(self.samples, "ack_lost") or 0) >= 1
                and all(integer(camera.get(n, {}), "attempts", 0) >= 2 for n in focus)
                and snapshot.get("duplicateRequests", 0) >= 1):
            self.issue("ACK_LOSS_RECOVERY_NOT_OBSERVED", sid, seq)
        if expected == "response-loss" and not all(
                vision.get(n, {}).get("outcomes", {}).get("RESPONSE_LOST", 0) == 1
                and vision.get(n, {}).get("outcomes", {}).get("REPLAYED", 0) >= 1 for n in focus):
            self.issue("VISION_REPLAY_NOT_OBSERVED", sid, seq)
        if expected in {"http-5xx", "timeout"}:
            reason = "VISION_HTTP_500" if expected == "http-5xx" else "TIMEOUT"
            if set(failed) != focus or missing or not all(reason in (server.get(n, {}).get("failure") or "") for n in focus):
                self.issue("EXPECTED_VISION_FAULT_NOT_OBSERVED", sid, seq, {"failed": failed, "missing": missing})
        if expected == "duplicate" and not (snapshot.get("duplicateRequests", 0) > 0
                                             and integer(camera.get(1, {}), "probe_status") in {200, 202}):
            self.issue("DUPLICATE_NOT_OBSERVED", sid, 1)
        if expected == "reorder" and 1 not in raw.get("outOfOrderSequences", []):
            self.issue("REORDER_NOT_OBSERVED", sid, 1)
        if expected == "missing" and (missing != [1] or failed or camera.get(1, {}).get("outcome") != "PROBE_OMITTED"):
            self.issue("EXPECTED_MISSING_NOT_OBSERVED", sid, 1)
        if expected == "conflict":
            first = camera.get(1, {})
            if (snapshot.get("checksumConflicts", 0) != 1 or integer(first, "probe_status") != 409
                    or not first.get("probe_sha256") or first["probe_sha256"] == first.get("sha256")):
                self.issue("CHECKSUM_CONFLICT_NOT_OBSERVED", sid, 1)
        if expected in {"saturation", "spool-limit"}:
            code = "QUEUE_DROPPED" if expected == "saturation" else "SPOOL_CAPACITY_LIMIT"
            if not any(server[n].get("failure") == code for n in failed):
                self.issue("EXPECTED_CAPACITY_FAILURE_NOT_OBSERVED", sid, detail=code)
        if expected == "load":
            allowed = {"QUEUE_DROPPED", "QUEUE_BLOCK_TIMEOUT", "SPOOL_CAPACITY_LIMIT", "SPOOL_WRITE_TIMEOUT"}
            for n in failed:
                if server[n].get("failure") not in allowed:
                    self.issue("UNEXPECTED_LOAD_FAILURE", sid, n, server[n].get("failure"))

    def cross_check_counters(self):
        status = read_json(self.path / "raw" / "mock.json", {}).get("body")
        if status:
            recorded = sum(row.get("mock_http_attempts", 0) for row in self.sessions)
            if recorded + status["rejectedBeforeLedger"] != status["requests"]:
                self.issue("MOCK_HTTP_COUNT_MISMATCH", detail={"ledger": recorded, "received": status["requests"]})
            delayed = next((a["session_id"] for a in self.assignments if a["group"] == "delayed"), None)
            if status["extraSession"] != delayed or status["baseDelayMs"] != self.c["vision_delay_ms"]:
                self.issue("MOCK_CONFIGURATION_MISMATCH", detail=status)
            sample_count = delta(self.samples, "vision_http_attempts")
            if sample_count is not None and (status["requests"] > sample_count or
                    self.c["expected"] in HEALTHY and status["requests"] != sample_count):
                self.issue("VISION_HTTP_COUNT_MISMATCH", detail={"server": sample_count, "mock": status["requests"]})
        else:
            self.issue("MOCK_STATUS_MISSING")
        camera_attempts = sum(row.get("camera_http_attempts", 0) for row in self.sessions)
        server_attempts = delta(self.samples, "frame_requests")
        if server_attempts is not None and self.c["expected"] in HEALTHY and camera_attempts != server_attempts:
            self.issue("CAMERA_HTTP_COUNT_MISMATCH", detail={"camera": camera_attempts, "server": server_attempts})
        spooled = delta(self.samples, "spooled")
        deleted = delta(self.samples, "spool_deleted")
        if self.c["expected"] == "spool-cleanup" and not spooled:
            self.issue("SPOOL_NOT_OBSERVED")
        if spooled and deleted is not None and deleted < spooled:
            self.issue("SPOOL_DELETE_ACCOUNTING", detail={"spooled": spooled, "deleted": deleted})


def details(frames, sessions):
    # Repeated trials keep only compact numeric values, not pooled frame dictionaries.
    keys = (*TIMINGS, "succeeded_server_elapsed_ns", "failed_server_elapsed_ns")
    groups = {group: {key: array("q") for key in keys} for group in ("normal", "delayed")}

    for source, names in ((frames, TIMINGS[:-3]), (sessions, TIMINGS[-3:])):
        for row in source:
            series = groups.get(row.get("group"))
            if series is None:
                continue
            for key in names:
                value = integer(row, key)
                if value is not None and value >= 0:
                    series[key].append(value)
                    if key == "server_elapsed_ns" and row.get("server_state") in {"SUCCEEDED", "FAILED"}:
                        series[row["server_state"].lower() + "_server_elapsed_ns"].append(value)
    return {group: {key: distribution(values) for key, values in series.items()}
            for group, series in groups.items()}


def summarize(path):
    config = read_json(path / "config.json")
    settings = config["settings"]
    execution = read_json(path / "execution.json", {"error": "EXECUTION_MISSING"})
    samples = read_samples(path)
    validator = Validator(path, settings, read_json(path / "assignments.json", []), execution, samples)
    passed = validator.run()
    write_csv(path / "frames.csv", FRAME_COLUMNS, validator.frames)
    write_csv(path / "sessions.csv", SESSION_COLUMNS, validator.sessions)
    write_json(path / "validation.json", {"passed": passed, "issues": validator.issues})
    frames, sessions = validator.frames, validator.sessions
    admitted = [row for row in sessions if row.get("session_id")]
    complete = sum(row.get("state") == "COMPLETE" for row in admitted)
    success = sum(row.get("server_succeeded", 0) for row in sessions)
    failed = sum(row.get("server_failed", 0) for row in sessions)
    generated = sum(row.get("camera_generated", 0) for row in sessions)
    starts = [row["first_reception_tick_ns"] for row in admitted if row.get("first_reception_tick_ns") is not None]
    ends = [row["terminal_tick_ns"] for row in admitted if row.get("terminal_tick_ns") is not None]
    window = (max(ends) - min(starts)) / 1e9 if starts and len(ends) == len(admitted) else None
    if window is not None and window <= 0:
        window = None
    classification = "aborted" if execution.get("safety_reason") else (
        "interrupted" if execution.get("cancelled") else (
            "timed_out" if "TIME_LIMIT" in (execution.get("error") or "") else (
                "invalid" if not passed else ("intentional_fault" if settings["expected"] in INTENTIONAL
                                               else ("complete" if complete == len(admitted) else "load_with_losses")))))
    processing = [row["processing"] for row in samples]

    def peak(current, high=None):
        observed = max((s[current] for s in processing), default=None)
        if high and len(processing) > 1 and processing[-1][high] > processing[0][high]:
            return max(observed, processing[-1][high])
        return observed

    summary = {
        "run_id": config["run_id"], "case": config["case"], "strategy": settings["strategy"],
        "jpeg_read_mode": settings.get("jpeg_read_mode", "BASELINE"),
        "policy": settings["policy"], "profiled": settings["profile"], "classification": classification,
        "dataset_sha256": hashlib.sha256(validator.dataset_path.read_bytes()).hexdigest()
                          if validator.dataset_path.is_file() else None,
        "validation_passed": passed, "safety_reason": execution.get("safety_reason"), "generated": generated,
        "succeeded": success, "failed": failed, "missing": sum(len(json.loads(r["missing_sequences"])) for r in admitted),
        "sessions_admitted": len(admitted), "sessions_complete": complete,
        "sessions_rejected": len(sessions) - len(admitted),
        "completion_rate": fraction(complete, len(admitted)), "frame_failure_or_loss_rate": fraction(generated - success, generated),
        "camera_retries": sum(r.get("camera_retries", 0) for r in sessions),
        "server_window_s": window, "throughput_fps": fraction(success, window),
        "peak_heap_bytes_sampled": max((s["heap_bytes"] for s in samples), default=None),
        "peak_queue_frames": peak("queuedFrames", "queueHighWater"), "peak_queue_bytes": peak("queueBytes", "queueBytesHighWater"),
        "peak_spool_bytes_sampled": peak("diskBytes"),
        "camera_jpeg_bytes": distribution([r["jpeg_bytes"] for r in frames if r["jpeg_bytes"] is not None]),
        "camera_abs_interval_deviation_ns": distribution([
            abs(r["interval_deviation_ns"]) for r in frames if r["sequence"] > 1 and r["interval_deviation_ns"] is not None
        ]), "gc_count": delta(samples, "gc_count"), "gc_pause_s": delta(samples, "gc_seconds"),
        "cpu_fraction": distribution([s["cpu_fraction"] for s in samples if s["cpu_fraction"] is not None]),
        "vision_http_attempts": delta(samples, "vision_http_attempts"), "vision_http_failures": delta(samples, "vision_http_failures"),
        "vision_retries": delta(samples, "vision_retries"), "ack_lost": delta(samples, "ack_lost"),
        "http_requests_all": delta(samples, "http_requests"), "frame_http_requests": delta(samples, "frame_requests"),
        "http_failure_rate": fraction(delta(samples, "http_failures") or 0, delta(samples, "http_requests")),
        "queue_saturations": delta(samples, "saturated"), "spooled": delta(samples, "spooled"),
        "spool_delete_failures": delta(samples, "spool_delete_failures"), "latency": details(frames, admitted),
    }
    write_json(path / "summary.json", summary)
    return summary


def aggregate(runs):
    buckets = defaultdict(list)
    for path, summary in runs:
        config = read_json(path / "config.json")
        settings = {k: v for k, v in config["settings"].items() if k != "repeats"}
        key = (config["case"], summary["classification"], summary["dataset_sha256"],
               json.dumps(config.get("jars_sha256", {}), sort_keys=True), json.dumps(settings, sort_keys=True))
        buckets[key].append((path, summary))
    results = []
    for (case, classification, dataset_sha256, jars, encoded), entries in buckets.items():
        current = {"case": case, "classification": classification, "settings": json.loads(encoded),
                   "runs": [s["run_id"] for _, s in entries], "dataset_sha256": dataset_sha256, "jars_sha256": json.loads(jars)}
        if classification in {"complete", "load_with_losses"}:
            # Pool per-frame and per-session observations, never individual-run percentiles.
            frames = (row for path, _ in entries for row in iter_csv(path / "frames.csv"))
            sessions = (row for path, _ in entries for row in iter_csv(path / "sessions.csv"))
            total_s = sum(s["server_window_s"] or 0 for _, s in entries)
            measured_success = sum(s["succeeded"] for _, s in entries if s["server_window_s"])
            current |= {"latency": details(frames, sessions), "throughput_fps": fraction(measured_success, total_s),
                        "completion_rate": fraction(sum(s["sessions_complete"] for _, s in entries),
                                                    sum(s["sessions_admitted"] for _, s in entries)),
                        "frame_failure_or_loss_rate": fraction(sum(s["generated"] - s["succeeded"] for _, s in entries),
                                                               sum(s["generated"] for _, s in entries)),
                        "resource": {metric: distribution([s[metric] for _, s in entries if s.get(metric) is not None])
                                     for metric in ("peak_heap_bytes_sampled", "peak_queue_frames", "peak_queue_bytes",
                                                    "peak_spool_bytes_sampled", "gc_count", "gc_pause_s")}}
        results.append(current)
    comparisons = defaultdict(list)
    for result in results:
        if result.get("throughput_fps") is None:
            continue
        factors = {k: v for k, v in result["settings"].items() if k not in {"strategy", "policy", "expected"}}
        comparisons[(result["classification"], result["dataset_sha256"], json.dumps(result["jars_sha256"], sort_keys=True),
                     json.dumps(factors, sort_keys=True))].append(result)
    for entries in comparisons.values():
        if len(entries) < 2:
            continue
        baseline = next((r for r in entries if r["settings"]["strategy"] == "SYNC"), entries[0])
        selectors = {
            "throughput_fps": lambda row: row["throughput_fps"],
            "normal_frame_p95_ns": lambda row: row["latency"]["normal"]["succeeded_server_elapsed_ns"]["p95"],
            "normal_session_p95_ns": lambda row: row["latency"]["normal"]["session_elapsed_ns"]["p95"],
            "mean_peak_heap_bytes": lambda row: row["resource"]["peak_heap_bytes_sampled"]["mean"],
        }
        for result in entries:
            changes = {}
            for key, read in selectors.items():
                value, base = read(result), read(baseline)
                changes[key] = 100 * (value - base) / base if value is not None and base else None
            result["delta_vs_baseline"] = {"baseline_case": baseline["case"], "percent": changes}
    return {"percentile": "nearest-rank ceil(p*n)", "stddev": "population",
            "results": results, "individual": [summary for _, summary in runs]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    summary = summarize(args.run)
    print(f"{summary['run_id']}: {summary['classification']}")
    return 0 if summary["validation_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

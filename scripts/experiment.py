#!/usr/bin/env python3
"""Run declared camera experiments with fresh owned JVMs and retain raw artifacts."""

import argparse
import fcntl
import hashlib
import platform
import json
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

from experiment_runtime import (
    Child, ExperimentError, Profiler, collect_metrics, endpoint, json_endpoint,
    metric_values, remaining, utc_now, wait_for, write_json,
)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "experiments" / "validation"))
from results import aggregate, summarize  # noqa: E402

SERVER = "http://127.0.0.1:8080"
MOCK = "http://127.0.0.1:8090"
SESSIONS = SERVER + "/api/sessions"
BUILD = ROOT / "build" / "libs"
VERSION = "omniguardy-streaming-lab-0.0.1-SNAPSHOT"
JARS = {name: BUILD / f"{VERSION}{suffix}.jar" for name, suffix in
        (("server", ""), ("mock", "-mock-vision"), ("camera", "-virtual-camera"))}
STRATEGIES = {"SYNC", "ASYNC_UNBOUNDED", "ASYNC_BOUNDED", "ASYNC_SESSION_QUEUE", "ASYNC_SESSION_FAIR"}
POLICIES = {"blocking", "drop", "disk-spooling"}
TERMINAL = {"COMPLETE", "INCOMPLETE"}
PROFILES = ROOT / "experiments" / "scenarios" / "profiles.json"


def load_settings(scenario, cases, override):
    catalog = json.loads(PROFILES.read_text())
    if not isinstance(override, dict):
        raise ValueError("Override must be a JSON object")
    defaults = catalog["defaults"] | {"jpeg_read_mode": "BASELINE"}
    unknown = override.keys() - defaults.keys()
    if unknown:
        raise ValueError("Unknown config keys: " + ", ".join(sorted(unknown)))
    selected = catalog["scenarios"][scenario]
    if len(set(cases)) != len(cases):
        raise ValueError("Case names must be unique")
    configured = []
    for case in cases or selected["cases"]:
        if case not in selected["cases"]:
            raise ValueError(f"Unknown scenario {scenario} case: {case}")
        config = defaults | selected["settings"] | selected["cases"][case] | override
        validate_settings(config)
        configured.append((case, config))
    return configured


def validate_settings(c):
    defaults = json.loads(PROFILES.read_text())["defaults"]
    for key, default in defaults.items():
        value = c[key]
        expected = (float, int) if key in {"sample_interval_s", "min_generated_fraction"} else (type(default),)
        if type(value) not in expected:
            raise ValueError(f"Invalid type for {key}")
        if type(value) is int and key != "seed" and value < 1 and key not in {
                "warmup_sessions", "start_interval_ms", "camera_retries", "vision_retries", "extra_delay_ms",
                "vision_delay_ms", "dump_limit", "fault_sequence"}:
            raise ValueError(f"{key} must be positive")
        if type(value) is int and key != "seed" and value < 0:
            raise ValueError(f"{key} must be nonnegative")
    limits = {
        "sessions": 32, "warmup_sessions": 32, "fps": 240, "duration_ms": 600_000,
        "width": 1920, "height": 1080, "quality": 100, "samples": 32, "workers": 128,
        "mock_concurrent": 64, "camera_senders": 64, "camera_buffer": 10_000,
        "camera_retries": 10, "vision_retries": 10, "camera_timeout_ms": 120_000,
        "camera_retry_interval_ms": 120_000, "camera_retry_timeout_ms": 300_000,
        "start_interval_ms": 60_000, "vision_delay_ms": 120_000, "extra_delay_ms": 120_000,
        "fault_delay_ms": 120_000, "fault_sequence": 1000, "safety_heap_percent": 100,
        "prometheus_port": 65535, "dump_limit": 10, "log_mib": 128, "repeats": 30, "timeout_s": 3600, "jfr_duration_s": 600, "jfr_max_mib": 256,
    }
    if any(c[key] > maximum for key, maximum in limits.items()):
        raise ValueError("Config value exceeds the supported process or resource limit")
    if c["strategy"] not in STRATEGIES or c["policy"] not in POLICIES:
        raise ValueError("Unknown strategy or backpressure policy")
    if c["jpeg_read_mode"] not in ("BASELINE", "OPTIMIZED"):
        raise ValueError("jpeg_read_mode must be BASELINE or OPTIMIZED")
    if c["fault"] not in {"none", "http-5xx", "timeout", "response-loss"}:
        raise ValueError("Unknown Vision fault")
    if c["expected"] not in {"complete", "load", "admission", "ack-loss", "response-loss", "http-5xx",
                             "timeout", "duplicate", "reorder", "missing", "conflict", "saturation", "spool-limit", "spool-cleanup"}:
        raise ValueError("Unknown validation expectation")
    if c["probe"] not in {"none", "duplicate", "reorder", "missing", "conflict"}:
        raise ValueError("Unknown camera probe")
    target = (c["fps"] * c["duration_ms"] + 999) // 1000
    if target > 1000 or c["width"] * c["height"] * c["samples"] > 32_000_000 or not -(2**63) <= c["seed"] < 2**63:
        raise ValueError("Capture exceeds configured dataset or frame limits")
    if c["probe"] != "none" and (c["sessions"] != 1 or c["camera_senders"] != 1 or target < 2):
        raise ValueError("A probe needs one camera, one sender and at least two frames")
    if c["extra_delay_ms"] and (c["sessions"] < 2 or c["start_interval_ms"] != 0):
        raise ValueError("Set at least two sessions and zero start interval for a delayed-session comparison")
    if not 0.05 <= c["sample_interval_s"] <= 60 or not 0 < c["min_generated_fraction"] <= 1:
        raise ValueError("Invalid sampling interval or minimum generated fraction")
    if len(c["dump_at_s"]) > 10 or any(type(x) is not int or x < 0 for x in c["dump_at_s"]):
        raise ValueError("Provide up to ten nonnegative integer dump offsets")
    if c["ack_loss"] and c["warmup_sessions"]:
        raise ValueError("Use independent JVM trials without warmup for ACK loss injection")


def enabled(c, key):
    return str(c[key]).lower()


def server_command(c, spool):
    settings = {
        "lab.strategy": c["strategy"], "lab.processing.policy": c["policy"],
        "lab.capture.jpeg-read-mode": c["jpeg_read_mode"],
        "lab.processing.workers": c["workers"], "lab.processing.queue-capacity": c["queue_capacity"],
        "lab.processing.queue-bytes": c["queue_bytes"], "lab.processing.session-capacity": c["session_capacity"],
        "lab.processing.session-bytes": c["session_bytes"], "lab.processing.session-in-flight": c["session_in_flight"],
        "lab.processing.block-timeout": f"{c['block_timeout_ms']}ms",
        "lab.processing.spool.directory": spool, "lab.processing.spool.max-files": c["spool_max_files"],
        "lab.processing.spool.max-bytes": c["spool_max_bytes"], "lab.processing.spool.wait-timeout": f"{c['spool_wait_ms']}ms",
        "lab.processing.admission.enabled": enabled(c, "admission"),
        "lab.processing.admission.max-active-sessions": c["admission_active_limit"],
        "lab.processing.admission.max-queued-frames": c["admission_max_queued"],
        "lab.processing.safety.max-duration": f"{c['safety_duration_s']}s",
        "lab.processing.safety.max-backlog": c["safety_backlog"],
        "lab.processing.safety.max-heap-percent": c["safety_heap_percent"],
        "lab.processing.ack-loss.enabled": enabled(c, "ack_loss"),
        "lab.processing.ack-loss.sequence": c["fault_sequence"],
        "lab.vision.max-concurrent": c["vision_concurrent"],
        "lab.vision.connect-timeout": f"{c['vision_connect_timeout_ms']}ms",
        "lab.vision.request-timeout": f"{c['vision_timeout_ms']}ms",
        "lab.vision.retries": c["vision_retries"],
        "lab.vision.retry-interval": f"{c['vision_retry_interval_ms']}ms",
        "lab.vision.retry-timeout": f"{c['vision_retry_timeout_ms']}ms",
    }
    return java("server", "256m", "512m", ["-Djdk.httpclient.connectionPoolSize=16"], settings)


def mock_command(c, delayed_id, warmup):
    params = {"delay-ms": c["vision_delay_ms"], "max-concurrent": c["mock_concurrent"],
              "fault": "none" if warmup else c["fault"], "fault-sequence": c["fault_sequence"],
              "fault-delay-ms": c["fault_delay_ms"], "extra-session": delayed_id or "",
              "extra-delay-ms": c["extra_delay_ms"] if delayed_id else 0}
    return java("mock", "64m", "256m", ["-Djdk.httpserver.maxConnections=128"], params)


def camera_command(c, ids, output, warmup):
    params = {key.replace("_", "-"): c[key] for key in
              ("fps", "duration_ms", "width", "height", "quality", "seed", "samples", "start_interval_ms")}
    params |= {"session-ids": ",".join(ids), "csv-dir": output, "max-sends": c["camera_senders"],
               "buffer": c["camera_buffer"], "timeout-ms": c["camera_timeout_ms"],
               "retries": c["camera_retries"], "retry-interval-ms": c["camera_retry_interval_ms"],
               "retry-timeout-ms": c["camera_retry_timeout_ms"], "probe": "none" if warmup else c["probe"]}
    return java("camera", "64m", "256m", ["-Djdk.httpclient.connectionPoolSize=8"], params)


def java(name, xms, xmx, flags, settings):
    return ["java", "-Xms" + xms, "-Xmx" + xmx, *flags, "-jar", str(JARS[name]),
            *(f"--{key}={value}" for key, value in settings.items())]


def describe_git():
    def git(*args):
        return subprocess.check_output(["git", "-C", str(ROOT), *args], text=True, timeout=5).strip()
    return {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain"))}


def artifact_hashes():
    hashes = {}
    for role, path in JARS.items():
        sha = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                sha.update(chunk)
        hashes[role] = sha.hexdigest()
    return hashes


def ports_free():
    for port in (8080, 8090):
        with socket.socket() as sock:
            sock.settimeout(0.25)
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                raise ExperimentError(f"Port {port} already has a listener")


def preflight(runs, configurations):
    for binary in ("java", "git"):
        if not shutil.which(binary):
            raise ExperimentError(f"Missing command: {binary}")
    java_version = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=5, check=True)
    if 'version "21' not in java_version.stderr:
        raise ExperimentError("Use a Java 21 runtime and matching jcmd")
    if any(c["profile"] for _, c in configurations) and not shutil.which("jcmd"):
        raise ExperimentError("Profiling requires jcmd from the Java 21 JDK")
    missing = [str(path) for path in JARS.values() if not path.is_file()]
    if missing:
        raise ExperimentError("Run ./gradlew bootJar virtualCameraJar mockVisionJar first. Missing: " + ", ".join(missing))
    if shutil.disk_usage(runs).free < max(c["min_free_mib"] for _, c in configurations) * 2**20:
        raise ExperimentError("Insufficient disk space")
    for port in {c["prometheus_port"] for _, c in configurations if c["require_monitoring"]}:
        if endpoint(f"http://127.0.0.1:{port}/-/ready")[0] != 200:
            raise ExperimentError("Prometheus is not ready. Start scripts/monitoring.sh start")
    ports_free()
    return java_version.stderr.splitlines()[0]


def prepare_sessions(c, count, warmup, deadline, sessions, artifact):
    for index in range(count):
        group = "delayed" if not warmup and c["extra_delay_ms"] and index == 0 else "normal"
        code, body = json_endpoint(SESSIONS, method="POST",
                                   body={"targetFps": c["fps"], "captureDurationMs": c["duration_ms"]},
                                   headers={"X-Lab-Session-Class": group}, timeout=min(1, remaining(deadline)))
        body = body or {}
        sid = body.get("sessionId")
        sessions.append({"camera_index": index, "camera_slot": sum(bool(s["session_id"]) for s in sessions) if sid else None,
                         "group": group, "status": code, "session_id": sid, "response": body})
        write_json(artifact, sessions)


def ready_monitor(config, deadline, process):
    if config["require_monitoring"]:
        url = f"http://127.0.0.1:{config['prometheus_port']}/api/v1/targets"

        def healthy():
            status, body = json_endpoint(url)
            return status == 200 and any(
                target["health"] == "up" and target["labels"].get("job") == "streaming-server"
                and target["scrapeUrl"].endswith("/actuator/prometheus")
                for target in body["data"]["activeTargets"]
            )
        wait_for(healthy, deadline, "Prometheus host scrape", (process,))


class Run:
    def __init__(self, directory, config, spool):
        self.path, self.c, self.spool = directory, config, spool
        self.processes = []
        self.records = {}
        self.samples = []
        self.sessions = []
        self.warmup = []
        self.profiler = None
        self.mock = None
        self.error = None
        self.cancelled = False
        self.unsafe = None
        self.deadline = 0
        for name in ("camera", "logs", "metrics", "raw", "warmup"):
            (self.path / name).mkdir(parents=True, exist_ok=True)

    def spawn(self, name, command):
        child = Child(name, command, self.path, self.c["log_mib"] * 2**20, self.records)
        self.processes.append(child)
        write_json(self.path / "processes.json", self.records)
        return child

    def start_mock(self, delayed, warmup):
        self.mock = self.spawn("mock-warmup" if warmup else "mock", mock_command(self.c, delayed, warmup))
        wait_for(lambda: json_endpoint(MOCK + "/vision/status")[0] == 200,
                 min(self.deadline, time.monotonic() + self.c["ready_timeout_s"]), "Mock Vision readiness", (self.mock,))

    def poll_camera_and_analysis(self, ids, camera, server, warmup=False):
        began = time.monotonic()
        next_sample = began
        outstanding = set(ids)
        camera_ended = False
        while True:
            left = remaining(self.deadline)
            for child in (server, self.mock):
                if child.process.poll() is not None:
                    raise ExperimentError(f"{child.name} exited early")
            if time.monotonic() >= next_sample and not warmup:
                sample = self.sample()
                if sample["processing"]["state"] == "ABORTED":
                    self.unsafe = sample["processing"]["stopReason"]
                    raise ExperimentError("SERVER_ABORTED: " + str(self.unsafe))
                if sample["heap_bytes"] * 100 >= self.c["safety_heap_percent"] * 512 * 2**20:
                    self.unsafe = "RUNNER_HEAP_LIMIT"
                    raise ExperimentError(self.unsafe)
                if sample["processing"]["queuedFrames"] >= self.c["safety_backlog"]:
                    self.unsafe = "RUNNER_BACKLOG_LIMIT"
                    raise ExperimentError(self.unsafe)
                if shutil.disk_usage(self.path).free < self.c["min_free_mib"] * 2**20:
                    self.unsafe = "RUNNER_DISK_LOW"
                    raise ExperimentError(self.unsafe)
                if self.profiler:
                    self.profiler.sample(time.monotonic() - began, sample["processing"]["queuedFrames"])
                next_sample = time.monotonic() + max(self.c["sample_interval_s"], self.c["timeout_s"] / 598)
            if camera.process.poll() is not None:
                if not camera_ended:
                    camera.stop()
                    camera_ended = True
                    if camera.process.returncode:
                        raise ExperimentError(f"Camera exited with {camera.process.returncode}")
                for sid in sorted(outstanding):
                    code, state = json_endpoint(SESSIONS + "/" + sid, timeout=min(1, remaining(self.deadline)))
                    if code == 200 and state["state"] in TERMINAL:
                        outstanding.remove(sid)
                if not outstanding:
                    code, mock_status = json_endpoint(MOCK + "/vision/status")
                    if code == 200 and mock_status["inFlight"] == 0:
                        code, pressure = json_endpoint(SESSIONS + "/processing")
                        if code == 200 and not pressure["queuedFrames"] and not pressure["activeWorkers"]:
                            if pressure["diskFiles"]:
                                raise ExperimentError("SPOOL_RESIDUAL_AFTER_DRAIN")
                            return
            time.sleep(min(left, 1, self.c["sample_interval_s"]))

    def warm(self, server):
        if not self.c["warmup_sessions"]:
            return
        self.start_mock(None, True)
        prepare_sessions(self.c, self.c["warmup_sessions"], True, self.deadline, self.warmup,
                         self.path / "warmup" / "sessions.json")
        ids = [entry["session_id"] for entry in self.warmup if entry["session_id"]]
        if len(ids) != self.c["warmup_sessions"]:
            raise ExperimentError("Warmup session admission failed")
        camera = self.spawn("camera-warmup", camera_command(self.c, ids, self.path / "warmup", True))
        self.poll_camera_and_analysis(ids, camera, server, warmup=True)
        for sid in ids:
            url = SESSIONS + "/" + sid
            code, result = json_endpoint(url + "/result", timeout=min(1, remaining(self.deadline)))
            if code != 200:
                raise ExperimentError("Warmup result unavailable")
            write_json(self.path / "warmup" / f"{sid}.server.json", result)
            deleted, _ = endpoint(url, method="DELETE", timeout=min(1, remaining(self.deadline)))
            if deleted != 204 or endpoint(url, timeout=min(1, remaining(self.deadline)))[0] != 404:
                raise ExperimentError("Warmup session cleanup failed")
        self.mock.stop()
        _, status = json_endpoint(SESSIONS + "/processing")
        _, raw = endpoint(SERVER + "/actuator/prometheus")
        if (any(status[field] for field in ("queuedFrames", "activeWorkers", "diskFiles")) or
                metric_values(raw, "lab_session_active") != [0.0]):
            raise ExperimentError("Warmup resources still active")

    def sample(self):
        item = collect_metrics(SERVER, self.path, len(self.samples))
        self.samples.append(item)
        with (self.path / "metrics" / "samples.jsonl").open("a", encoding="utf-8") as output:
            output.write(json.dumps(item, ensure_ascii=False) + "\n")
        return item

    def collect(self):
        # Keep partial records when one endpoint fails. The extra collection budget is bounded.
        deadline = time.monotonic() + 10
        errors = []
        for entry in self.sessions:
            sid = entry["session_id"]
            if not sid:
                continue
            for source, url in (("server", f"{SESSIONS}/{sid}/result"), ("vision", f"{MOCK}/vision/sessions/{sid}")):
                try:
                    code, value = json_endpoint(url, timeout=min(0.5, remaining(deadline)))
                    write_json(self.path / "raw" / f"{sid}.{source}.json", {"status": code, "body": value})
                except (OSError, ValueError, ExperimentError) as ex:
                    errors.append({"session_id": sid, "source": source, "error": str(ex)})
        for name, url in (("processing", SESSIONS + "/processing"), ("mock", MOCK + "/vision/status")):
            try:
                code, value = json_endpoint(url, timeout=min(0.5, remaining(deadline)))
                write_json(self.path / "raw" / f"{name}.json", {"status": code, "body": value})
                if name == "processing" and value and value.get("state") == "ABORTED":
                    self.unsafe = value.get("stopReason")
            except (OSError, ValueError, ExperimentError) as ex:
                errors.append({"source": name, "error": str(ex)})
        write_json(self.path / "raw" / "collection-errors.json", errors)

    def execute(self):
        self.deadline = time.monotonic() + self.c["timeout_s"]
        try:
            ports_free()
            if shutil.disk_usage(self.path).free < self.c["min_free_mib"] * 2**20:
                raise ExperimentError("Insufficient disk space before run")
            server = self.spawn("server", server_command(self.c, self.spool))
            deadline = min(self.deadline, time.monotonic() + self.c["ready_timeout_s"])
            def healthy():
                code, state = json_endpoint(SERVER + "/actuator/health")
                return code == 200 and state.get("status") == "UP"

            wait_for(healthy, deadline, "Streaming Server readiness", (server,))
            ready_monitor(self.c, deadline, server)
            self.warm(server)
            prepare_sessions(self.c, self.c["sessions"], False, self.deadline, self.sessions,
                             self.path / "assignments.json")
            ids = [entry["session_id"] for entry in self.sessions if entry["session_id"]]
            if not ids:
                raise ExperimentError("No measurement sessions admitted")
            delayed = next((entry["session_id"] for entry in self.sessions if entry["group"] == "delayed"), None)
            self.start_mock(delayed, False)
            self.sample()
            if self.c["profile"]:
                self.profiler = Profiler(server, self.path, self.c)
                self.profiler.start()
            camera = self.spawn("camera", camera_command(self.c, ids, self.path / "camera", False))
            self.poll_camera_and_analysis(ids, camera, server)
            self.sample()
        except (ExperimentError, OSError, ValueError, InterruptedError, KeyboardInterrupt) as ex:
            self.cancelled = isinstance(ex, (InterruptedError, KeyboardInterrupt))
            self.error = "INTERRUPTED" if self.cancelled else str(ex)
        finally:
            try:
                if self.error:
                    for child in self.processes:
                        if child.name.startswith("camera") and child.process.poll() is None:
                            child.stop()
                if self.processes:
                    self.collect()
                if self.profiler:
                    self.profiler.stop()
            except (OSError, ValueError, ExperimentError) as ex:
                self.error = self.error or f"COLLECTION_FAILED: {ex}"
            finally:
                # 카메라부터 닫고 서버에 Worker 정리를 맡긴 뒤 Mock을 종료한다.
                order = {"camera": 0, "server": 1, "mock": 2}
                for child in sorted(self.processes, key=lambda item: order[item.name.split("-")[0]]):
                    try:
                        child.stop()
                    except (OSError, subprocess.TimeoutExpired) as ex:
                        self.error = self.error or f"CLEANUP_FAILED: {child.name}: {ex}"
            write_json(self.path / "processes.json", self.records)
            residual = sorted(str(p.relative_to(self.spool)) for p in self.spool.rglob("*.jpg") if p.is_file())
            write_json(self.path / "execution.json", {"error": self.error, "safety_reason": self.unsafe,
                       "cancelled": self.cancelled, "finished_at": utc_now(), "residual_jpegs": residual,
                       "processes_alive": [child.name for child in self.processes if child.process.poll() is None]})
        return summarize(self.path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["0", "1", "2", "3", "4", "5"])
    parser.add_argument("--case", action="append", default=[], help="Run named cases in the given order")
    parser.add_argument("--config", type=Path, help="JSON settings overrides")
    parser.add_argument("--step-config", type=Path, action="append", default=[],
                        help="Explicit step overrides, applied above --config; may be repeated")
    parser.add_argument("--repeats", type=int, help="Number of repetitions")
    parser.add_argument("--order", choices=["rotate", "listed"], default="rotate")
    args = parser.parse_args()
    override = json.loads(args.config.read_text()) if args.config else {}
    if args.repeats is not None and isinstance(override, dict):
        override["repeats"] = args.repeats
    if not isinstance(override, dict):
        raise ValueError("Override must be a JSON object")
    configurations = []
    if args.step_config:
        for i, path in enumerate(args.step_config, 1):
            step = json.loads(path.read_text())
            if not isinstance(step, dict):
                raise ValueError("Step override must be a JSON object")
            settings = override | step
            if args.repeats is not None:
                settings["repeats"] = args.repeats
            configurations.extend((f"{case}-step{i:02}", c) for case, c in load_settings(args.scenario, args.case, settings))
    else:
        configurations = load_settings(args.scenario, args.case, override)
    repetitions = {c["repeats"] for _, c in configurations}
    if len(repetitions) != 1:
        raise ValueError("All cases in a batch need the same repetition count")
    repeats = repetitions.pop()
    runs = ROOT / "results" / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    batch_id = utc_now().replace("+00:00", "Z").replace(":", "") + "-" + uuid.uuid4().hex[:8]
    batch = ROOT / "results" / "batches" / batch_id
    interrupted = False

    def cancel(_signal, _frame):
        nonlocal interrupted
        if not interrupted:
            interrupted = True
            raise InterruptedError("Experiment interrupted")

    signal.signal(signal.SIGINT, cancel)
    signal.signal(signal.SIGTERM, cancel)
    summaries = []
    with (runs / ".runner.lock").open("a") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        runtime = preflight(runs, configurations)
        revision = describe_git()
        jars = artifact_hashes()
        batch.mkdir(parents=True)
        spool = runs / ".spool"
        for repetition in range(repeats):
            offset = repetition % len(configurations) if args.order == "rotate" else 0
            order = configurations[offset:] + configurations[:offset]
            for index, (case, config) in enumerate(order):
                if interrupted:
                    break
                run_id = f"{batch_id}-{repetition + 1:02}-{index + 1:02}-{case}"
                path = runs / run_id
                path.mkdir()
                write_json(path / "config.json", {"run_id": run_id, "batch_id": batch_id,
                           "scenario": args.scenario, "case": case, "repetition": repetition + 1,
                           "position": index + 1, "started_at": utc_now(), "git": revision,
                           "java": runtime, "platform": platform.platform(), "jars_sha256": jars, "settings": config,
                           "heaps": {"server": ["256m", "512m"], "camera": ["64m", "256m"], "mock": ["64m", "256m"]}})
                print(f"Running {run_id}", flush=True)
                summary = Run(path, config, spool).execute()
                summaries.append((path, summary))
                write_json(batch / "aggregate.json", aggregate(summaries))
                print(f"{run_id} {summary['classification']}", flush=True)
    print(f"Batch results: {batch}")
    return 130 if interrupted else int(any(not summary["validation_passed"] for _, summary in summaries))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, ExperimentError, subprocess.SubprocessError) as exc:
        print(f"Experiment setup failed: {exc}", file=sys.stderr)
        sys.exit(2)

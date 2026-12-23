"""Standard-library process, HTTP and sampling helpers for an owned experiment run."""

import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib import error, request


class ExperimentError(RuntimeError):
    pass


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, value):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temp.replace(path)


def endpoint(url, *, method="GET", body=None, headers=None, timeout=1.0):
    headers = dict(headers or {})
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    try:
        reply = request.urlopen(request.Request(url, data, headers, method=method), timeout=timeout)
    except error.HTTPError as ex:
        reply = ex
    with reply:
        return reply.status, reply.read().decode("utf-8")


def json_endpoint(url, **kwargs):
    status, body = endpoint(url, **kwargs)
    return status, json.loads(body) if body else None


def remaining(deadline):
    left = deadline - time.monotonic()
    if left <= 0:
        raise ExperimentError("TIME_LIMIT")
    return left


def wait_for(check, deadline, description, processes=()):
    while True:
        for child in processes:
            if child.process.poll() is not None:
                raise ExperimentError(f"{child.name} exited during {description}: {child.process.returncode}")
        try:
            if check():
                return
        except (OSError, ValueError):
            pass
        try:
            time.sleep(min(0.2, remaining(deadline)))
        except ExperimentError as ex:
            raise ExperimentError(f"TIME_LIMIT: {description}") from ex


class Child:
    def __init__(self, name, argv, directory, log_bytes, records):
        self.name = name
        self.path = directory / "logs" / (name + ".log")
        self.record = {"pid": None, "argv": [str(arg) for arg in argv], "started_at": utc_now(),
                       "exit_code": None, "log_truncated": False}
        records[name] = self.record
        self.process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        start_new_session=True)
        self.record["pid"] = self.process.pid
        self.reader = threading.Thread(target=self._log, args=(log_bytes,), daemon=True)
        try:
            self.reader.start()
        except RuntimeError:
            self._signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self._signal(signal.SIGKILL)
                self.process.wait()
            self.process.stdout.close()
            raise

    def _log(self, limit):
        # Pipes are drained even after the per-process file budget is exhausted.
        with self.process.stdout as pipe, self.path.open("wb") as output:
            while chunk := pipe.read1(65536):
                accepted = min(limit, len(chunk))
                output.write(chunk[:accepted])
                limit -= accepted
                if accepted < len(chunk):
                    self.record["log_truncated"] = True

    def stop(self):
        if self.process.poll() is None:
            self.record["cleanup_signal"] = "SIGTERM"
            self._signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.record["cleanup_signal"] = "SIGKILL"
                self._signal(signal.SIGKILL)
                self.process.wait(timeout=3)
        self.reader.join(timeout=2)
        self.record["exit_code"] = self.process.returncode
        self.record.setdefault("ended_at", utc_now())

    def _signal(self, sig):
        # A retained Popen handle is the ownership token. No external PID files are read.
        if self.process.poll() is None:
            try:
                os.killpg(self.process.pid, sig)
            except ProcessLookupError:
                pass


class Profiler:
    def __init__(self, child, directory, settings):
        self.child = child
        self.path = directory / "profiling"
        self.path.mkdir()
        self.settings = settings
        self.commands = []
        self.dumps = 0
        self.next_dump = iter(sorted(settings["dump_at_s"]))
        self.scheduled = next(self.next_dump, None)
        self.active = False

    def command(self, output, *args):
        if self.child.process.poll() is not None:
            return False
        jcmd = shutil.which("jcmd")
        try:
            with (self.path / output).open("wb") as stream:
                result = subprocess.run([jcmd, str(self.child.process.pid), *args], stdout=stream,
                                        stderr=subprocess.STDOUT, timeout=5, check=False)
            status = result.returncode
        except (OSError, subprocess.TimeoutExpired) as ex:
            status = str(ex)
        self.commands.append({"command": args[0], "status": status, "file": output})
        return status == 0

    def start(self):
        self.command("heap-start.txt", "GC.heap_info")
        self.command("jvm.txt", "VM.command_line")
        self.active = self.command("jfr-start.txt", "JFR.start", "name=StreamingLab",
                                   "settings=profile", f"duration={self.settings['jfr_duration_s']}s",
                                   f"maxsize={self.settings['jfr_max_mib']}m",
                                   f"filename={self.path / 'streaming.jfr'}")

    def sample(self, elapsed, queue):
        if self.dumps >= self.settings["dump_limit"]:
            return
        due = self.scheduled is not None and elapsed >= self.scheduled
        if due or queue >= self.settings["dump_queue_threshold"]:
            self.dumps += 1
            if due:
                self.scheduled = next(self.next_dump, None)
            self.command(f"threads-{self.dumps:02}.txt", "Thread.print", "-l")

    def stop(self):
        if self.active and not (self.path / "streaming.jfr").exists():
            self.command("jfr-stop.txt", "JFR.stop", "name=StreamingLab",
                         f"filename={self.path / 'streaming.jfr'}")
        self.command("heap-end.txt", "GC.heap_info")
        write_json(self.path / "commands.json", self.commands)


METRIC = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s.*)?$')


def metric_values(text, name, labels=None, label_pattern=None):
    values = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = METRIC.fullmatch(line)
        if match is None or match[1] != name:
            continue
        if labels and any(f'{key}="{value}"' not in (match[2] or "") for key, value in labels.items()):
            continue
        if label_pattern and not re.search(label_pattern, match[2] or ""):
            continue
        value = float(match[3])
        if value == value and abs(value) != float("inf"):
            values.append(value)
    return values


def collect_metrics(server, directory, index):
    status, processing = json_endpoint(server + "/api/sessions/processing")
    code, raw = endpoint(server + "/actuator/prometheus")
    if status != 200 or code != 200:
        raise ExperimentError("Metrics or processing status unavailable")
    (directory / "metrics" / f"{index:04}.prom").write_text(raw, encoding="utf-8")
    sums = lambda name, labels=None: sum(metric_values(raw, name, labels))
    cpu = metric_values(raw, "process_cpu_usage")
    if not metric_values(raw, "lab_strategy_info") or not metric_values(raw, "jvm_memory_used_bytes", {"area": "heap"}):
        raise ExperimentError("Required Micrometer metrics are missing")
    return {
        "at": utc_now(), "monotonic_ns": time.monotonic_ns(), "processing": processing,
        "heap_bytes": sums("jvm_memory_used_bytes", {"area": "heap"}),
        "heap_committed_bytes": sums("jvm_memory_committed_bytes", {"area": "heap"}),
        "heap_max_bytes": sum(x for x in metric_values(raw, "jvm_memory_max_bytes", {"area": "heap"}) if x >= 0),
        "gc_count": sums("jvm_gc_pause_seconds_count"), "gc_seconds": sums("jvm_gc_pause_seconds_sum"),
        "cpu_fraction": cpu[0] if cpu else None, "threads": sums("jvm_threads_live_threads"),
        "vision_http_attempts": sums("lab_vision_request_seconds_count"),
        "vision_http_failures": sums("lab_vision_http_failure_total"),
        "vision_retries": sums("lab_vision_retries_total"),
        "ack_lost": sums("lab_frame_ack_lost_total"),
        "frame_requests": sums("lab_streaming_frame_request_seconds_count"),
        "http_requests": sums("http_server_requests_seconds_count"),
        "http_failures": sum(metric_values(raw, "http_server_requests_seconds_count",
                                            label_pattern=r'(?:^|,)status="[45][0-9]{2}"(?:,|$)')),
        "spool_deleted": sums("lab_spool_cleanup_total", {"outcome": "success", "phase": "frame"}),
        "spool_delete_failures": sums("lab_spool_cleanup_total", {"outcome": "failure"}),
        "saturated": sums("lab_queue_events_total", {"outcome": "saturated"}),
        "spooled": sums("lab_queue_events_total", {"outcome": "spooled"}),
    }

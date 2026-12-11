"""Exercise the reviewed collector configs against local OTLP and Elastic stubs.

Run explicitly with OTELCOL_TEST_BINARY=/path/to/otelcol-contrib. This test
starts only loopback listeners and does not connect to a real Elasticsearch.
"""

import gzip
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.metrics.v1.metrics_pb2 import AGGREGATION_TEMPORALITY_CUMULATIVE, AGGREGATION_TEMPORALITY_DELTA

ROOT = Path(__file__).resolve().parents[3]
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
SPAN_ID = "00f067aa0ba902b7"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ElasticStub(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, body, status=200):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Elastic-Product", "Elasticsearch")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.reply({"version": {"number": "9.2.0"}, "tagline": "You Know, for Search"})

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        self.server.requests.append((self.path, body, dict(self.headers)))
        if urllib.parse.urlsplit(self.path).path.endswith("/_bulk"):
            lines = [json.loads(line) for line in body.splitlines() if line]
            actions = lines[::2]
            self.reply({"errors": False, "items": [{next(iter(a)): {"status": 201}} for a in actions]})
        elif self.path.startswith(("/_otlp/", "/apm/")):
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
        else:
            self.reply({"error": "unexpected endpoint"}, 404)


def send_signal(port, signal, payload):
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/v1/{signal}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=1) as response:
        assert response.status == 200


def send_logs(port):
    payload = {
        "resourceLogs": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "open-workshop-website"}}]},
            "scopeLogs": [{"scope": {"name": "ow.test"}, "logRecords": [{
                "timeUnixNano": str(time.time_ns()),
                "severityNumber": 9,
                "severityText": "INFO",
                "body": {"stringValue": "collector correlation test"},
                "traceId": TRACE_ID,
                "spanId": SPAN_ID,
            }]}],
        }],
    }
    send_signal(port, "logs", payload)


def send_metrics(port, started, count):
    timestamp = str(time.time_ns())
    send_signal(port, "metrics", {"resourceMetrics": [{"scopeMetrics": [{"metrics": [
        {"name": "ow.test.counter", "unit": "1", "sum": {"isMonotonic": True,
         "aggregationTemporality": 2, "dataPoints": [{"startTimeUnixNano": str(started),
         "timeUnixNano": timestamp, "asInt": str(count)}]}},
        {"name": "ow.test.duration", "unit": "ms", "histogram": {"aggregationTemporality": 2,
         "dataPoints": [{"startTimeUnixNano": str(started), "timeUnixNano": timestamp,
         "count": str(count), "sum": 2 * count, "bucketCounts": [str(count), "0"],
         "explicitBounds": [10]}]}},
    ]}]}]})


def send_traces(port):
    now = time.time_ns()
    send_signal(port, "traces", {"resourceSpans": [{"scopeSpans": [{"spans": [{
        "traceId": TRACE_ID, "spanId": SPAN_ID, "name": "collector test", "kind": 2,
        "startTimeUnixNano": str(now - 1000), "endTimeUnixNano": str(now),
    }]}]}]})


class CollectorPipelineTest(unittest.TestCase):
    def test_storage_routes_all_signals(self):
        binary = os.environ["OTELCOL_TEST_BINARY"]
        backend = ThreadingHTTPServer(("127.0.0.1", 0), ElasticStub)
        backend.requests = []
        thread = threading.Thread(target=backend.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(backend.server_close)
        self.addCleanup(backend.shutdown)
        port = free_port()
        url = f"http://127.0.0.1:{backend.server_port}"
        env = os.environ | {
            "OW_STORAGE_OTEL_LISTEN": f"127.0.0.1:{port}",
            "OW_STORAGE_OTEL_HISTOGRAM_STALENESS": "15m",
            "OW_ELASTIC_OTLP_BASE_URL": url + "/_otlp",
            "OW_ELASTIC_URL": url,
            "OW_ELASTIC_METRICS_API_KEY": "test-metrics",
            "OW_ELASTIC_LOGS_API_KEY": "test-logs",
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            base_config = Path(temp_dir) / "base.yaml"
            base_config.write_text(
                "processors:\n  memory_limiter:\n    check_interval: 1s\n"
                "    limit_mib: 128\n    spike_limit_mib: 32\n"
                "  batch:\n    timeout: 200ms\n"
                "exporters:\n  otlphttp/nginx:\n    endpoint: " + url + "/apm\n",
                encoding="utf-8",
            )
            with tempfile.TemporaryFile(mode="w+") as output:
                process = subprocess.Popen([
                    binary, "--config", str(base_config), "--config",
                    str(ROOT / "config/otel-collector-storage.fragment.yaml"),
                ], env=env, stdout=output, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 20
                    while True:
                        try:
                            send_logs(port)
                            break
                        except (OSError, urllib.error.URLError):
                            if process.poll() is not None or time.monotonic() >= deadline:
                                output.seek(0)
                                self.fail("collector failed to start: " + output.read())
                            time.sleep(0.1)
                    started = time.time_ns() - 2_000_000_000
                    send_metrics(port, started, 1)
                    send_metrics(port, started, 2)
                    send_traces(port)
                    while time.monotonic() < deadline:
                        paths = {urllib.parse.urlsplit(path).path for path, _, _ in backend.requests}
                        if {"/_bulk", "/_otlp/v1/metrics", "/apm/v1/traces"} <= paths:
                            break
                        time.sleep(0.1)
                    requests = {urllib.parse.urlsplit(path).path: (body, headers)
                                for path, body, headers in backend.requests}
                    if not {"/_bulk", "/_otlp/v1/metrics", "/apm/v1/traces"} <= requests.keys():
                        output.seek(0)
                        self.fail(f"missing signals; got {list(requests)}: " + output.read())
                    action, document = [json.loads(line) for line in requests["/_bulk"][0].splitlines()]
                    self.assertEqual(next(iter(action.values()))["_index"], "logs-ow_storage-default")
                    self.assertEqual(document["trace"]["id"], TRACE_ID)
                    self.assertEqual(document["span"]["id"], SPAN_ID)
                    scheme, key = requests["/_bulk"][1]["Authorization"].split(" ", 1)
                    self.assertEqual((scheme.lower(), key), ("apikey", "test-logs"))
                    metrics_body, metrics_headers = requests["/_otlp/v1/metrics"]
                    self.assertIn(b"ow.test.counter", metrics_body)
                    self.assertIn(b"ow_storage", metrics_body)
                    self.assertEqual(metrics_headers.get("Authorization"), "ApiKey test-metrics")
                    metric_message = ExportMetricsServiceRequest.FromString(metrics_body)
                    metrics = [metric for resource in metric_message.resource_metrics
                               for scope in resource.scope_metrics for metric in scope.metrics]
                    counter = next(metric for metric in metrics if metric.name == "ow.test.counter")
                    histogram = next(metric for metric in metrics if metric.name == "ow.test.duration")
                    self.assertEqual(counter.sum.aggregation_temporality, AGGREGATION_TEMPORALITY_CUMULATIVE)
                    self.assertEqual(histogram.histogram.aggregation_temporality, AGGREGATION_TEMPORALITY_DELTA)
                    self.assertEqual(histogram.histogram.data_points[0].count, 1)
                    self.assertEqual(list(histogram.histogram.data_points[0].bucket_counts), [1, 0])
                    self.assertTrue(requests["/apm/v1/traces"][0])
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                        output.seek(0)
                        self.fail("collector did not stop cleanly: " + output.read())

    def test_base_logs_reach_ecs_with_trace_context(self):
        binary = os.environ["OTELCOL_TEST_BINARY"]
        backend = ThreadingHTTPServer(("127.0.0.1", 0), ElasticStub)
        backend.requests = []
        thread = threading.Thread(target=backend.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(backend.server_close)
        self.addCleanup(backend.shutdown)
        port = free_port()
        env = os.environ | {
            "OW_BASE_OTEL_LISTEN": f"127.0.0.1:{port}",
            "OW_BASE_OTEL_MEMORY_CHECK_INTERVAL": "1s",
            "OW_BASE_OTEL_MEMORY_LIMIT_MIB": "128",
            "OW_BASE_OTEL_MEMORY_SPIKE_MIB": "32",
            "OW_BASE_OTEL_BATCH_TIMEOUT": "200ms",
            "OW_BASE_OTEL_BATCH_SIZE": "512",
            "OW_ELASTIC_URL": f"http://127.0.0.1:{backend.server_port}",
            "OW_ELASTIC_LOGS_API_KEY": "test-key",
        }
        with tempfile.TemporaryFile(mode="w+") as output:
            process = subprocess.Popen(
                [binary, "--config", str(ROOT / "config/otel-collector-base.example.yaml")],
                env=env, stdout=output, stderr=subprocess.STDOUT,
            )
            try:
                deadline = time.monotonic() + 15
                while True:
                    try:
                        send_logs(port)
                        break
                    except (OSError, urllib.error.URLError):
                        if process.poll() is not None or time.monotonic() >= deadline:
                            output.seek(0)
                            self.fail("collector failed to start: " + output.read())
                        time.sleep(0.1)
                while not backend.requests and time.monotonic() < deadline:
                    time.sleep(0.1)
                if not backend.requests:
                    output.seek(0)
                    self.fail("collector did not export logs: " + output.read())
                path, body, _ = backend.requests[0]
                self.assertTrue(urllib.parse.urlsplit(path).path.endswith("/_bulk"), path)
                action, document = [json.loads(line) for line in body.splitlines()]
                self.assertEqual(next(iter(action.values()))["_index"], "logs-ow_base-default")
                self.assertEqual(document["message"], "collector correlation test")
                self.assertEqual(document["trace"]["id"], TRACE_ID)
                self.assertEqual(document["span"]["id"], SPAN_ID)
                self.assertEqual(document["service"]["name"], "open-workshop-website")
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    output.seek(0)
                    self.fail("collector did not stop cleanly: " + output.read())


if __name__ == "__main__":
    unittest.main()

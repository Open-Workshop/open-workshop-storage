"""Exercise the dashboard against disposable loopback Elasticsearch/Kibana.

This writes synthetic telemetry and imports a saved object. Never point it at a
real instance. Requires tests/integration/observability/requirements.txt.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest, ExportMetricsServiceResponse
from opentelemetry.proto.common.v1.common_pb2 import KeyValue
from opentelemetry.proto.metrics.v1.metrics_pb2 import AGGREGATION_TEMPORALITY_CUMULATIVE, AGGREGATION_TEMPORALITY_DELTA

ROOT = Path(__file__).resolve().parents[3]


def request(url, data=None, headers=None):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            content = response.read()
            if response.headers.get_content_type() == "application/x-protobuf":
                result = ExportMetricsServiceResponse.FromString(content)
                if result.partial_success.rejected_data_points:
                    raise RuntimeError(f"Rejected telemetry: {result.partial_success.error_message}")
                return {}
            return json.loads(content) if content else {}
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{url}: {error.code} {error.read().decode()}") from error


def attrs(**values):
    result = []
    for key, value in values.items():
        item = KeyValue(key=key)
        item.value.string_value = value
        result.append(item)
    return result


def metric_sample():
    result = ExportMetricsServiceRequest()
    run_id = uuid.uuid4().hex
    # Keep both counter samples in a completed hour, even near an hour boundary.
    hour = int(time.time()) // 3600 * 3600 - 3600
    timestamps = [(hour + 600) * 10**9, (hour + 1200) * 10**9]
    start = (hour + 300) * 10**9

    def resource(service, instance):
        rm = result.resource_metrics.add()
        rm.resource.attributes.extend(attrs(**{
            "data_stream.dataset": "ow_storage", "service.name": service,
            "service.instance.id": instance + "-" + run_id, "deployment.environment": "test",
        }))
        return rm.scope_metrics.add().metrics

    def gauge(metrics, name, rows):
        m = metrics.add(name=name)
        for labels, value in rows:
            p = m.gauge.data_points.add(as_int=value, time_unix_nano=timestamps[-1])
            p.attributes.extend(attrs(**labels))

    def counter(metrics, name, rows):
        m = metrics.add(name=name)
        m.sum.aggregation_temporality = AGGREGATION_TEMPORALITY_CUMULATIVE
        m.sum.is_monotonic = True
        for labels, last in rows:
            for timestamp, value in zip(timestamps, (0, last)):
                p = m.sum.data_points.add(as_int=value, start_time_unix_nano=start, time_unix_nano=timestamp)
                p.attributes.extend(attrs(**labels))

    for instance in ("loader-a", "loader-b"):
        m = resource("open-workshop-storage-loader", instance)
        gauge(m, "ow.storage.loader.queue.jobs", [({"state": "queued"}, 5), ({"state": "running"}, 1)])
        gauge(m, "ow.storage.loader.hot_queue.files", [({"state": "waiting"}, 3), ({"state": "reserved"}, 2), ({"state": "stored"}, 4)])
        gauge(m, "ow.storage.loader.hot_queue.max_files", [({}, 50)])
        gauge(m, "ow.storage.loader.hot_queue.bytes", [({"state": "waiting"}, 3 * 2**30), ({"state": "reserved"}, 2 * 2**30), ({"state": "stored"}, 4 * 2**30)])
        gauge(m, "ow.storage.loader.hot_queue.max_bytes", [({}, 15 * 2**30)])
        counter(m, "ow.storage.loader.callbacks", [({"outcome": "success"}, 20), ({"outcome": "pending"}, 8), ({"outcome": "error"}, 3)])
        counter(m, "ow.storage.loader.source.bytes", [({}, 10 * 2**30)])
    m = resource("open-workshop-storage-distributor", "distributor-a")
    gauge(m, "ow.storage.hot_cache.bytes", [({"state": "live"}, 60 * 2**20), ({"state": "pending"}, 10 * 2**20), ({"state": "deleting"}, 5 * 2**20)])
    gauge(m, "ow.storage.hot_cache.capacity", [({}, 150 * 2**20)])
    gauge(m, "ow.storage.read_ahead.resident", [({}, 8 * 2**20)])
    gauge(m, "ow.storage.read_ahead.capacity", [({}, 64 * 2**20)])
    gauge(m, "ow.storage.shared_ranges.bytes", [({"kind":"cached"}, 12 * 2**20), ({"kind":"capacity"}, 32 * 2**20)])
    gauge(m, "ow.storage.hot_cache.index.entries", [({}, 101)])
    gauge(m, "ow.storage.hot_cache.queue", [({}, 7)])
    counter(m, "ow.storage.distributor.unavailable", [({"reason":"reader_limit"}, 3)])
    counter(m, "ow.storage.hot_cache.promotion_reads", [({"kind":"hit"}, 8), ({"kind":"miss"}, 2)])
    counter(m, "ow.storage.read_ahead.ranges", [({"kind":"fetched"}, 10), ({"kind":"served"}, 9)])
    counter(m, "ow.storage.read_ahead.bytes", [({"kind":"fetched"}, 1000), ({"kind":"emitted"}, 950)])
    counter(m, "ow.storage.s3.read.bytes", [({"source": "hot", "outcome": "success", "operation": "archive"}, 3000), ({"source": "primary", "outcome": "success", "operation": "archive"}, 1000)])
    counter(m, "ow.storage.s3.reads", [({"source": "hot", "outcome": "error", "operation": "archive"}, 3), ({"source": "primary", "outcome": "invalid", "operation": "archive"}, 2)])
    histogram = m.add(name="ow.storage.s3.read.duration", unit="ms")
    histogram.histogram.aggregation_temporality = AGGREGATION_TEMPORALITY_DELTA
    for source in ("hot", "primary"):
        p = histogram.histogram.data_points.add(start_time_unix_nano=timestamps[0], time_unix_nano=timestamps[1], count=10, sum=550)
        p.attributes.extend(attrs(source=source, outcome="success", operation="archive"))
        p.explicit_bounds.extend([10, 100, 1000])
        p.bucket_counts.extend([1, 8, 1, 0])
    updates = m.add(name="ow.storage.hot_cache.index.duration", unit="ms")
    updates.histogram.CopyFrom(histogram.histogram)
    for point, kind in zip(updates.histogram.data_points, ("publish", "retire")):
        del point.attributes[:]
        point.attributes.extend(attrs(kind=kind, outcome="ok"))
    return result.SerializeToString()


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="backslashreplace")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--elasticsearch", required=True)
    parser.add_argument("--kibana", required=True)
    args = parser.parse_args()
    for url in (args.elasticsearch, args.kibana):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme != "http" or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            raise SystemExit("Only disposable loopback HTTP services are permitted")
    es, kibana = args.elasticsearch.rstrip("/"), args.kibana.rstrip("/")
    payload = metric_sample()
    request(es + "/_otlp/v1/metrics", payload, {"Content-Type": "application/x-protobuf"})
    request(es + "/_refresh", b"", {"Content-Type": "application/json"})
    dashboard = ROOT / "config/kibana-storage-dashboard.ndjson"
    saved = json.loads(dashboard.read_text(encoding="utf-8"))
    panels = json.loads(saved["attributes"]["panelsJSON"])
    start = datetime.fromtimestamp(time.time() - 3 * 3600, timezone.utc).isoformat()
    end = datetime.fromtimestamp(time.time(), timezone.utc).isoformat()
    for panel in panels:
        config = panel["embeddableConfig"]
        query = config["attributes"]["state"]["query"]["esql"]
        query = query.replace("?_tstart", f'TO_DATETIME("{start}")').replace("?_tend", f'TO_DATETIME("{end}")')
        result = request(es + "/_query", json.dumps({"query": query}).encode(), {"Content-Type": "application/json"})
        rows = result["values"]
        if not rows:
            raise AssertionError(f"No results for {config['title']}")
        columns = [column["name"] for column in result["columns"]]
        named = [dict(zip(columns, row)) for row in rows]
        if config["title"] == "Очередь Loader · задания":
            assert next(row["value"] for row in named if row["series"] == "В очереди") == 5, named
        expected = {
            "Уведомления Manager · за час": {"Итог подтверждён": 40, "Ожидаем перемещения": 16, "Ошибка доставки": 6},
            "Кэш диапазонов · память, МиБ": {"В кэше": 12, "Лимит": 32},
            "Горячий кэш · записи в памяти": {"Диапазоны": 101},
            "Горячий кэш · очередь событий": {"В очереди": 7},
            "Очередь загрузок · файлы": {"Ждут приёма": 3, "Зарезервировано": 2, "Принято": 4},
            "Очередь загрузок · ГиБ": {"Ждут приёма": 3, "Зарезервировано": 2, "Принято": 4},
            "Горячий кэш S3 · ГиБ": {"Доступно": 60 / 1024, "Записывается": 10 / 1024, "Удаляется": 5 / 1024},
            "Лимит горячего кэша · % занято": {"Занято": 50},
        }.get(config["title"])
        if expected:
            assert {row["series"]: row["value"] for row in named} == expected, named
        if config["title"] == "Лимиты очереди · % занято":
            assert named[0]["files_pct"] == 12 and named[0]["bytes_pct"] == 40, named
        if config["title"] == "Чтение S3 · доли байтов, %":
            shares = {row["series"]: row["value"] for row in named}
            assert abs(shares["Горячий кэш"] / shares["Основное S3"] - 3) < 0.01, named
        print(config["title"], "rows:", len(rows))
    # A fresh installation can have queue data before other instruments have
    # emitted anything. Missing metric mappings must produce an empty panel.
    populated = ExportMetricsServiceRequest.FromString(payload)
    boot = ExportMetricsServiceRequest()
    boot.resource_metrics.add().CopyFrom(populated.resource_metrics[0])
    resource = boot.resource_metrics[0]
    for attribute in resource.resource.attributes:
        if attribute.key == "data_stream.dataset":
            attribute.value.string_value = "ow_storage_boot"
        if attribute.key == "service.instance.id":
            attribute.value.string_value += "-boot"
    metrics = resource.scope_metrics[0].metrics
    queue = next(m for m in metrics if m.name == "ow.storage.loader.queue.jobs")
    from opentelemetry.proto.metrics.v1.metrics_pb2 import Metric
    saved_queue = Metric()
    saved_queue.CopyFrom(queue)
    del metrics[:]
    metrics.add().CopyFrom(saved_queue)
    request(es + "/_otlp/v1/metrics", boot.SerializeToString(), {"Content-Type": "application/x-protobuf"})
    request(es + "/_refresh", b"", {"Content-Type": "application/json"})
    for panel in panels:
        query = panel["embeddableConfig"]["attributes"]["state"]["query"]["esql"]
        query = query.replace("metrics-ow_storage.otel-*", "metrics-ow_storage_boot.otel-*")
        query = query.replace("?_tstart", f'TO_DATETIME("{start}")').replace("?_tend", f'TO_DATETIME("{end}")')
        result = request(es + "/_query", json.dumps({"query": query}).encode(), {"Content-Type": "application/json"})
        title = panel["embeddableConfig"]["title"]
        assert bool(result["values"]) == (title == "Очередь Loader · задания"), (title, result["values"])
    print("Fresh installation: missing metrics return empty panels")
    boundary = "----ow-storage-dashboard-" + uuid.uuid4().hex
    content = dashboard.read_bytes()
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="dashboard.ndjson"\r\nContent-Type: application/ndjson\r\n\r\n'.encode() + content + f'\r\n--{boundary}--\r\n'.encode())
    imported = request(kibana + "/api/saved_objects/_import?overwrite=true", body, {"Content-Type": f"multipart/form-data; boundary={boundary}", "kbn-xsrf": "local-test"})
    if not imported.get("success"):
        raise AssertionError(imported)
    print("Imported dashboard:", saved["id"])


if __name__ == "__main__":
    main()

"""Build the optional Storage operations dashboard from the checked-in Lens template.

Run from the repository root with Python 3. No Kibana or network access required.
The generated Saved Object still needs validation/import on the target version.
"""
import argparse
import copy
import json
import uuid
from pathlib import Path

TEMPLATE = Path("config/kibana-blurhash-dashboard.ndjson")
OUTPUT = Path("config/kibana-storage-dashboard.ndjson")
NAMESPACE = uuid.UUID("ee1675aa-7a69-4731-a410-7f4df798c58d")
BASE = 'SET unmapped_fields="NULLIFY"; TS metrics-ow_storage.otel-* | WHERE @timestamp >= ?_tstart AND @timestamp < ?_tend'


def gauge(metric, scale=None):
    fields = f"value = MAX(LAST_OVER_TIME({metric}))"
    q = f"{BASE} | STATS {fields} BY bucket = TBUCKET(1 hour), state = attributes.state"
    q += ' | EVAL series = CASE(state == "queued", "В очереди", state == "running", "В работе", state == "waiting", "Ждут приёма", state == "reserved", "Зарезервировано", state == "stored", "Принято", state == "live", "Доступно", state == "pending", "Записывается", state == "deleting", "Удаляется", state)'
    if scale:
        q += f" | EVAL value = value / {scale}.0"
    return q + " | WHERE value IS NOT NULL | SORT bucket"


def queue_utilization():
    return (
        f"{BASE} | STATS files = MAX(LAST_OVER_TIME(ow.storage.loader.hot_queue.files)), file_limit = MAX(LAST_OVER_TIME(ow.storage.loader.hot_queue.max_files)), bytes = MAX(LAST_OVER_TIME(ow.storage.loader.hot_queue.bytes)), byte_limit = MAX(LAST_OVER_TIME(ow.storage.loader.hot_queue.max_bytes)) BY bucket = TBUCKET(1 hour), state = attributes.state"
        ' | EVAL occupied_files = CASE(state == "reserved" OR state == "stored", COALESCE(files, 0), 0), occupied_bytes = CASE(state == "reserved" OR state == "stored", COALESCE(bytes, 0), 0)'
        ' | STATS occupied_files = SUM(occupied_files), occupied_bytes = SUM(occupied_bytes), file_limit = MAX(file_limit), byte_limit = MAX(byte_limit) BY bucket'
        ' | EVAL files_pct = CASE(file_limit > 0, 100.0 * occupied_files / file_limit, null), bytes_pct = CASE(byte_limit > 0, 100.0 * occupied_bytes / byte_limit, null)'
        ' | WHERE files_pct IS NOT NULL OR bytes_pct IS NOT NULL | SORT bucket'
    )


def cache_utilization():
    return (
        f"{BASE} | STATS used = MAX(LAST_OVER_TIME(ow.storage.hot_cache.bytes)), capacity = MAX(LAST_OVER_TIME(ow.storage.hot_cache.capacity)) BY bucket = TBUCKET(1 hour), state = attributes.state"
        ' | EVAL used = CASE(state == "live" OR state == "pending" OR state == "deleting", COALESCE(used, 0), 0)'
        ' | STATS used = SUM(used), capacity = MAX(capacity) BY bucket'
        ' | EVAL value = CASE(capacity > 0, 100.0 * used / capacity, null), series = "Занято" | WHERE value IS NOT NULL | SORT bucket'
    )


def counter(metric, condition, dimensions, series):
    return (
        f"{BASE} | WHERE {condition}"
        f" | STATS value = SUM(INCREASE({metric})) BY bucket = TBUCKET(1 hour), {dimensions}"
        f" | EVAL series = {series} | WHERE value IS NOT NULL | SORT bucket"
    )


PANELS = [
    ("Буфер архивов · память, МиБ", "Последнее значение активных буферов и настроенный лимит резерва; временные копии S3 и данные, уже переданные HTTP, сюда не входят. При нескольких процессах значения суммируются.", f'{BASE} | STATS used = SUM(LAST_OVER_TIME(ow.storage.read_ahead.resident)), limit = SUM(LAST_OVER_TIME(ow.storage.read_ahead.capacity)) BY bucket = TBUCKET(1 hour) | EVAL files_pct = used / 1048576.0, bytes_pct = limit / 1048576.0 | WHERE files_pct IS NOT NULL OR bytes_pct IS NOT NULL | SORT bucket', "МиБ", "multiline"),
    ("Буфер архивов · диапазоны", "Фактически прочитанные объединённые диапазоны и выданные логические диапазоны; повторно использованные показаны отдельно. Это не число S3 GET: горячий кэш может разделить чтение.", counter("ow.storage.read_ahead.ranges", 'attributes.kind == "fetched" OR attributes.kind == "served" OR attributes.kind == "reused"', 'kind = attributes.kind', 'CASE(kind == "fetched", "Загружено", kind == "reused", "Повторно из буфера", "Выдано впервые")'), "Диапазоны", "line"),
    ("Буфер архивов · байты", "Завершённые чтения, байты, выданные HTTP, и неиспользованные байты. Прерванное S3-чтение не учитывается; повторные выдачи считаются снова, а HTTP не гарантирует доставку клиенту. Неиспользованное учитывается при освобождении буфера.", counter("ow.storage.read_ahead.bytes", 'attributes.kind == "fetched" OR attributes.kind == "emitted" OR attributes.kind == "unused"', 'kind = attributes.kind', 'CASE(kind == "fetched", "Загружено", kind == "emitted", "Выдано HTTP", "Не использовано")'), "Байты", "line"),
    ("Очередь Loader · задания", "Ожидающие и выполняемые задания. Максимум среди наблюдателей общей БД; последний час может включать уже остановленный процесс.", gauge("ow.storage.loader.queue.jobs"), "Задания", "line"),
    ("Очередь загрузок · файлы", "Ждущие файлы ещё не занимают горячее S3. Максимум среди наблюдателей общей очереди; занятую долю лимитов смотри ниже.", gauge("ow.storage.loader.hot_queue.files"), "Файлы", "line"),
    ("Очередь загрузок · ГиБ", "Размеры ожидающих, зарезервированных и принятых файлов. Ждущие файлы ещё не занимают S3; максимум среди наблюдателей.", gauge("ow.storage.loader.hot_queue.bytes", 1073741824), "ГиБ", "line"),
    ("Горячий кэш S3 · ГиБ", "Зарезервированные объёмы пакетов по состоянию, а не независимый подсчёт объектов S3. Занятую долю лимита смотри ниже.", gauge("ow.storage.hot_cache.bytes", 1073741824), "ГиБ", "line"),
    ("Лимиты очереди · % занято", "Доля лимита по числу файлов и размеру: учитываются только зарезервированные и принятые, без ожидающих. Максимум среди наблюдателей одной очереди.", queue_utilization(), "%", "multiline"),
    ("Лимит горячего кэша · % занято", "Сумма доступных, записываемых и удаляемых резервов относительно настроенного лимита; максимум среди наблюдателей одной БД.", cache_utilization(), "%", "line"),
    ("Чтение S3 · доли байтов, %", "100% успешно прочитанных Distributor байтов: горячий кэш и основное хранилище. Это доли байтов, не доли скачиваний; счётчики приблизительны на границах часа.", counter("ow.storage.s3.read.bytes", 'attributes.outcome == "success"', 'source = attributes.source', 'CASE(source == "hot", "Горячий кэш", source == "primary", "Основное S3", source)'), "Байты", "bar_percentage_stacked"),
    ("Ошибки чтения S3 · за час", "Неуспешные и повреждённые диапазоны по источнику. Отсутствие точек может означать как отсутствие ошибок, так и отсутствие телеметрии.", counter("ow.storage.s3.reads", 'attributes.outcome == "error" OR attributes.outcome == "invalid"', 'source = attributes.source, outcome = attributes.outcome', 'CONCAT(CASE(source == "hot", "Горячий кэш", "Основное S3"), " · ", CASE(outcome == "invalid", "повреждено", "ошибка"))'), "Попытки", "bar_stacked"),
    ("Чтение S3 · P95, мс", "95-й процентиль длительности успешного чтения диапазона из S3, оценённый по гистограмме; это не время полного скачивания.", f'{BASE} | WHERE attributes.outcome == "success" | STATS value = PERCENTILE(ow.storage.s3.read.duration, 95) BY bucket = TBUCKET(1 hour), source = attributes.source | EVAL series = CASE(source == "hot", "Горячий кэш", source == "primary", "Основное S3", source) | WHERE value IS NOT NULL | SORT bucket', "мс", "line"),
    ("Уведомления Manager · за час", "Каждый запрос к Manager учитывается отдельно. Ожидание перемещения заканчивается повторным запросом. Подтверждение означает, что Manager записал итог обработки файла.", counter("ow.storage.loader.callbacks", 'attributes.outcome IN ("success", "pending", "error")', 'outcome = attributes.outcome', 'CASE(outcome == "success", "Итог подтверждён", outcome == "pending", "Ожидаем перемещения", "Ошибка доставки")'), "Попытки", "bar_stacked"),
    ("Подготовка архивов · ГиБ за час", "Прочитанный исходный объём при завершённой подготовке; повторы учитываются повторно, это не объём, опубликованный в S3.", f'{BASE} | STATS value = SUM(INCREASE(ow.storage.loader.source.bytes)) BY bucket = TBUCKET(1 hour) | EVAL value = value / 1073741824.0, series = "Исходные данные" | WHERE value IS NOT NULL | SORT bucket', "ГиБ", "line"),
    ("Кэш диапазонов · память, МиБ", "Готовые диапазоны и заданный лимит их объёма. Активные чтения учитываются отдельно. По процессам берётся сумма.", f'{BASE} | WHERE attributes.kind IN ("cached", "capacity") | STATS value = SUM(LAST_OVER_TIME(ow.storage.shared_ranges.bytes)) BY bucket = TBUCKET(1 hour), kind = attributes.kind | EVAL value = value / 1048576.0, series = CASE(kind == "cached", "В кэше", "Лимит") | WHERE value IS NOT NULL | SORT bucket', "МиБ", "line"),
    ("Distributor · ответы 503 за час", "На каком этапе не удалось начать выдачу архива, файла или BlurHash. Ошибки после отправки заголовков в этот счётчик не входят.", counter("ow.storage.distributor.unavailable", "attributes.reason IS NOT NULL", "reason = attributes.reason", "reason"), "Ответы", "bar_stacked"),
    ("Горячий кэш · записи в памяти", "Число доступных диапазонов в памяти Distributor на момент последней выборки.", f'{BASE} | STATS value = SUM(LAST_OVER_TIME(ow.storage.hot_cache.index.entries)) BY bucket = TBUCKET(1 hour) | EVAL series = "Диапазоны" | WHERE value IS NOT NULL | SORT bucket', "Записи", "line"),
    ("Горячий кэш · обновление P95, мс", "Полная загрузка из MySQL, применение опубликованного пакета и снятие пакета с чтения. Передача объектов в S3 учитывается отдельно.", f'{BASE} | WHERE attributes.kind IN ("load", "publish", "retire") AND attributes.outcome == "ok" | STATS value = PERCENTILE(ow.storage.hot_cache.index.duration, 95) BY bucket = TBUCKET(1 hour), kind = attributes.kind | EVAL series = CASE(kind == "load", "Загрузка", kind == "publish", "Публикация", "Снятие") | WHERE value IS NOT NULL | SORT bucket', "мс", "line"),
    ("Горячий кэш · очередь событий", "Ожидающие события на момент опроса. Пропущенные события учитываются отдельным счётчиком.", f'{BASE} | STATS value = SUM(LAST_OVER_TIME(ow.storage.hot_cache.queue)) BY bucket = TBUCKET(1 hour) | EVAL series = "В очереди" | WHERE value IS NOT NULL | SORT bucket', "События", "line"),
    ("Горячий кэш · наличие данных за час", "Находились ли байты в памяти к моменту фоновой обработки завершённого чтения. Промах сам по себе не запускает повторное чтение S3.", counter("ow.storage.hot_cache.promotion_reads", 'attributes.kind IN ("hit", "miss")', 'kind = attributes.kind', 'CASE(kind == "hit", "Доступны", "Отсутствуют")'), "События", "bar_stacked"),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify the generated object is up to date")
    args = parser.parse_args()
    template = json.loads(TEMPLATE.read_text(encoding="utf-8").splitlines()[0])
    templates = json.loads(template["attributes"]["panelsJSON"])
    base_panel, multiline_panel = templates[0], templates[2]
    panels = []
    for index, (title, description, query, label, style) in enumerate(PANELS):
        panel = copy.deepcopy(multiline_panel if style == "multiline" else base_panel)
        panel_id = str(uuid.uuid5(NAMESPACE, title))
        panel["panelIndex"] = panel_id
        panel["gridData"] = {"x": (index % 2) * 24, "y": (index // 2) * 10, "w": 24, "h": 10, "i": panel_id}
        config = panel["embeddableConfig"]
        config["title"], config["description"] = title, description
        state = config["attributes"]["state"]
        state["query"]["esql"] = query
        layer = next(iter(state["datasourceStates"]["textBased"]["layers"].values()))
        layer["query"]["esql"] = query
        if style == "multiline":
            labels = ("Буферы", "Лимит") if title == "Буфер архивов · память, МиБ" else ("Файлы", "Объём")
            layer["columns"][1].update({"fieldName": "files_pct", "label": labels[0]})
            layer["columns"][2].update({"fieldName": "bytes_pct", "label": labels[1]})
            # Lens otherwise labels the shared Y axis with the first series
            # name ("Файлы"), which is misleading for the volume percentage.
            state["visualization"]["axisTitlesVisibilitySettings"]["yLeft"] = False
        else:
            layer["columns"][1].update({"fieldName": "value", "label": label})
            layer["columns"][2]["fieldName"] = "series"
            state["visualization"]["preferredSeriesType"] = style
            state["visualization"]["layers"][0]["seriesType"] = style
            if style == "bar_percentage_stacked":
                # The stacked axis is percentages, not the underlying bytes.
                state["visualization"]["axisTitlesVisibilitySettings"]["yLeft"] = False
        panels.append(panel)
    obj = copy.deepcopy(template)
    obj["id"] = str(uuid.uuid5(NAMESPACE, "dashboard"))
    obj["attributes"].update({
        "title": "Open Workshop · Storage",
        "description": "Очереди Loader, S3 и горячий кэш: метрики без зависимости от сэмплирования трасс.",
        "panelsJSON": json.dumps(panels, ensure_ascii=False, separators=(",", ":")),
    })
    generated = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
    if args.check:
        if not OUTPUT.exists() or OUTPUT.read_text(encoding="utf-8") != generated:
            raise SystemExit("Storage dashboard is out of date; run python scripts/build_storage_dashboard.py")
    else:
        OUTPUT.write_text(generated, encoding="utf-8")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Simulate partial repacking on a disposable snapshot; never write to S3."""

import argparse
from array import array
from collections import Counter, defaultdict, deque
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import statistics
import time

import msgpack
import pymysql
import zstandard


def load_weights(path):
    result = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        fields = line.split("\t")
        if len(fields) != 3:
            raise ValueError("bad mod weights row")
        mod_id, game, downloads = fields
        result[int(mod_id)] = (
            int(game),
            max(0, int(downloads)) if downloads != "NULL" else 0,
        )
    return result


def read_sample(db, modulus, bucket, weights, exclude_games):
    ids, digests, archives = {}, [], []
    decoder = zstandard.ZstdDecompressor()
    with db.cursor(pymysql.cursors.SSCursor) as cur:
        cur.execute(
            "SELECT object_key,manifest FROM ow_dedup_archives WHERE MOD(CRC32(object_key),%s)=%s",
            (modulus, bucket),
        )
        for key, blob in cur:
            parts = key.decode("utf-8").split("/")
            mod_id = (
                int(parts[2])
                if len(parts) >= 4
                and parts[:2] == ["archive", "mods"]
                and parts[2].isdigit()
                else None
            )
            game, downloads = weights.get(mod_id, (None, 0))
            if game in exclude_games:
                continue
            if not blob.startswith(b"OWM1"):
                raise ValueError("unsupported manifest")
            manifest = msgpack.unpackb(
                decoder.decompress(blob[4:], max_output_size=64 * 1024 * 1024),
                raw=False,
            )
            files = []
            for file in manifest["files"]:
                seq = array("I")
                for chunk in file["chunks"]:
                    digest = chunk["id"]
                    node = ids.get(digest)
                    if node is None:
                        node = len(digests)
                        if node >= 2**31:
                            raise ValueError("sample exceeds array capacity")
                        ids[digest] = node
                        digests.append(digest)
                    seq.append(node)
                if seq:
                    files.append(seq)
            split_hash = hashlib.blake2b(
                key, digest_size=8, person=b"ow-split"
            ).digest()
            is_train = int.from_bytes(split_hash, "big") % 10 < 8
            archives.append((is_train, game, downloads, files))
    return ids, digests, archives


def read_locations(db, ids, digests):
    count = len(digests)
    sizes, offsets, packs = (
        array("I", [0]) * count,
        array("Q", [0]) * count,
        array("I", [0]) * count,
    )
    pack_ids = {}
    seen = 0
    with db.cursor() as cur:
        for first in range(0, count, 500):
            batch = digests[first : first + 500]
            placeholders = ",".join(["UNHEX(%s)"] * len(batch))
            cur.execute(
                "SELECT digest,pack_id,pack_offset,stored_bytes FROM ow_dedup_chunks WHERE digest IN ("
                + placeholders
                + ")",
                [d.hex() for d in batch],
            )
            for digest, pack, offset, size in cur:
                node = ids[digest]
                pack_index = pack_ids.setdefault(pack, len(pack_ids))
                packs[node], offsets[node], sizes[node] = pack_index, offset, size
                seen += 1
    if seen != count or any(size == 0 for size in sizes):
        raise ValueError(f"snapshot has missing chunk locations: {seen}/{count}")
    pack_bytes = [0] * len(pack_ids)
    with db.cursor() as cur:
        keys = list(pack_ids)
        for first in range(0, len(keys), 500):
            batch = keys[first : first + 500]
            placeholders = ",".join(["UNHEX(%s)"] * len(batch))
            cur.execute(
                "SELECT id,stored_bytes FROM ow_dedup_packs WHERE id IN ("
                + placeholders
                + ")",
                [key.hex() for key in batch],
            )
            for pack, size in cur:
                pack_bytes[pack_ids[pack]] = size
    if any(size == 0 for size in pack_bytes):
        raise ValueError("missing pack metadata")
    return sizes, offsets, packs, pack_bytes


def score_edges(archives, weighted=False):
    scores = Counter()
    for train, _game, downloads, files in archives:
        if train:
            weight = 1 + math.log1p(downloads) if weighted else 1
            for seq in files:
                for a, b in zip(seq, seq[1:]):
                    if a != b:
                        scores[(a << 32) | b] += weight
    return scores


def score_coaccess(archives, neighbors):
    scores = Counter()
    for train, _game, _downloads, files in archives:
        if not train:
            continue
        recent = deque(maxlen=neighbors)
        for node in itertools.chain.from_iterable(files):
            for other in recent:
                if node != other:
                    a, b = min(node, other), max(node, other)
                    scores[(a << 32) | b] += 1
            recent.append(node)
    return scores


def propose(scores, sizes, old_offsets, old_packs, old_pack_count, pack_limit, minimum):
    n = len(sizes)
    parent = array("I", range(n))
    head, tail = array("I", range(n)), array("I", range(n))
    total = array("Q", sizes)
    successor = array("i", [-1]) * n
    count = array("I", [1]) * n

    def find(node):
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    joined = 0
    for encoded, weight in sorted(scores.items(), key=lambda pair: (-pair[1], pair[0])):
        if weight < minimum:
            break
        left, right = encoded >> 32, encoded & 0xFFFFFFFF
        a, b = find(left), find(right)
        if (
            a == b
            or tail[a] != left
            or head[b] != right
            or total[a] + total[b] > pack_limit
        ):
            continue
        successor[left] = right
        parent[b] = a
        tail[a] = tail[b]
        total[a] += total[b]
        count[a] += count[b]
        joined += 1

    new_packs, new_offsets = array("I", old_packs), array("Q", old_offsets)
    moved = set()
    new_pack = old_pack_count
    current_size = 0
    made_packs = 0
    for root in range(n):
        if parent[root] != root or count[root] < 2:
            continue
        if current_size and current_size + total[root] > pack_limit:
            new_pack += 1
            current_size = 0
        if current_size == 0:
            made_packs += 1
        node = head[root]
        while node != -1:
            moved.add(node)
            new_packs[node] = new_pack
            new_offsets[node] = current_size
            current_size += sizes[node]
            node = successor[node]
    return new_packs, new_offsets, moved, made_packs, joined


def propose_coaccess(
    scores, sizes, old_offsets, old_packs, old_pack_count, pack_limit, minimum
):
    """Form undirected chains: nearby chunks need not be read in pack order."""
    n = len(sizes)
    parent, head, tail = (
        array("I", range(n)),
        array("I", range(n)),
        array("I", range(n)),
    )
    total, count = array("Q", sizes), array("I", [1]) * n
    neighbor_a, neighbor_b = array("i", [-1]) * n, array("i", [-1]) * n

    def find(node):
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    def link(node, other):
        if neighbor_a[node] == -1:
            neighbor_a[node] = other
        elif neighbor_b[node] == -1:
            neighbor_b[node] = other
        else:
            raise ValueError("non-endpoint selected")

    joined = 0
    for encoded, weight in sorted(scores.items(), key=lambda pair: (-pair[1], pair[0])):
        if weight < minimum:
            break
        left, right = encoded >> 32, encoded & 0xFFFFFFFF
        a, b = find(left), find(right)
        if (
            a == b
            or left not in (head[a], tail[a])
            or right not in (head[b], tail[b])
            or total[a] + total[b] > pack_limit
        ):
            continue
        outer_a = tail[a] if head[a] == left else head[a]
        outer_b = tail[b] if head[b] == right else head[b]
        link(left, right)
        link(right, left)
        parent[b] = a
        head[a], tail[a] = outer_a, outer_b
        total[a] += total[b]
        count[a] += count[b]
        joined += 1
    new_packs, new_offsets = array("I", old_packs), array("Q", old_offsets)
    moved = set()
    new_pack = old_pack_count
    current_size = made_packs = 0
    for root in range(n):
        if parent[root] != root or count[root] < 2:
            continue
        if current_size and current_size + total[root] > pack_limit:
            new_pack += 1
            current_size = 0
        if current_size == 0:
            made_packs += 1
        node, previous = head[root], -1
        walked = 0
        while node != -1:
            walked += 1
            if walked > count[root]:
                raise ValueError("cycle in proposed chunk chain")
            moved.add(node)
            new_packs[node], new_offsets[node] = new_pack, current_size
            current_size += sizes[node]
            following = (
                neighbor_a[node] if neighbor_a[node] != previous else neighbor_b[node]
            )
            previous, node = node, following
        if walked != count[root]:
            raise ValueError("incomplete proposed chunk chain")
    return new_packs, new_offsets, moved, made_packs, joined


def count_gets(files, sizes, offsets, packs, max_range):
    gets = 0
    for seq in files:
        previous_pack = None
        previous_end = 0
        length = 0
        for node in seq:
            size, start, pack = sizes[node], offsets[node], packs[node]
            if size > max_range:
                raise ValueError("range limit is smaller than a chunk")
            if (
                previous_pack == pack
                and start == previous_end
                and length + size <= max_range
            ):
                length += size
            else:
                gets += 1
                length = size
            previous_pack, previous_end = pack, start + size
    return gets


def lookahead_archive(
    files, sizes, offsets, packs, max_range, max_chunks, max_bytes, max_gap
):
    """Simulate bounded lookahead across files; preserve original output order."""
    sequential_gets = count_gets(files, sizes, offsets, packs, max_range)
    payload = sum(sizes[node] for seq in files for node in seq)
    fetched = requests = 0
    pending = []
    pending_bytes = 0

    def flush(nodes):
        by_pack = defaultdict(dict)
        for node in nodes:
            pack, start, size = packs[node], offsets[node], sizes[node]
            existing = by_pack[pack].setdefault(start, size)
            if existing != size:
                raise ValueError("different chunks overlap at the same offset")
        total_requests = total_bytes = 0
        for ranges in by_pack.values():
            begin = end = None
            for start, size in sorted(ranges.items()):
                finish = start + size
                if (
                    begin is not None
                    and start <= end + max_gap
                    and finish - begin <= max_range
                ):
                    end = max(end, finish)
                else:
                    if begin is not None:
                        total_requests += 1
                        total_bytes += end - begin
                    begin, end = start, finish
            if begin is not None:
                total_requests += 1
                total_bytes += end - begin
        return total_requests, total_bytes

    for node in itertools.chain.from_iterable(files):
        size = sizes[node]
        if size > max_bytes:
            raise ValueError("lookahead memory limit is smaller than a chunk")
        if pending and (len(pending) >= max_chunks or pending_bytes + size > max_bytes):
            a, b = flush(pending)
            requests, fetched = requests + a, fetched + b
            pending, pending_bytes = [], 0
        pending.append(node)
        pending_bytes += size
    if pending:
        a, b = flush(pending)
        requests, fetched = requests + a, fetched + b
    if requests > sequential_gets or (
        requests == sequential_gets and fetched >= payload
    ):
        return sequential_gets, payload, payload
    return requests, fetched, payload


def lookahead_file(
    seq, sizes, offsets, packs, max_range, max_chunks, max_bytes, max_gap
):
    return lookahead_archive(
        [seq], sizes, offsets, packs, max_range, max_chunks, max_bytes, max_gap
    )


def describe_lookahead(
    archives, sizes, offsets, packs, max_range, max_chunks, max_bytes, max_gap
):
    groups = {"all": [], "train": [], "holdout": []}
    games = defaultdict(list)
    for train, game, downloads, files in archives:
        gets, fetched, payload = lookahead_archive(
            files, sizes, offsets, packs, max_range, max_chunks, max_bytes, max_gap
        )
        entry = (gets, fetched, payload, downloads)
        groups["all"].append(entry)
        groups["train" if train else "holdout"].append(entry)
        games[str(game)].append(entry)
    output = {}
    for name, rows in groups.items():
        if not rows:
            output[name] = {"archives": 0}
            continue
        weight = sum(row[3] for row in rows)
        output[name] = {
            "archives": len(rows),
            "gets_total_one_each": sum(row[0] for row in rows),
            "gets_mean": sum(row[0] for row in rows) / len(rows),
            "gets_median": statistics.median(row[0] for row in rows),
            "gets_p95": sorted(row[0] for row in rows)[math.ceil(0.95 * len(rows)) - 1],
            "gets_mean_weighted_lifetime_downloads": (
                sum(row[0] * row[3] for row in rows) / weight if weight else None
            ),
            "fetched_bytes_one_each": sum(row[1] for row in rows),
            "payload_bytes_one_each": sum(row[2] for row in rows),
        }
    output["by_game"] = {
        game: {
            "archives": len(rows),
            "gets_total_one_each": sum(row[0] for row in rows),
            "fetched_bytes_one_each": sum(row[1] for row in rows),
            "payload_bytes_one_each": sum(row[2] for row in rows),
        }
        for game, rows in sorted(games.items())
    }
    return output


def describe(archives, sizes, offsets, packs, max_range):
    groups = {"all": [], "train": [], "holdout": []}
    games = defaultdict(list)
    for train, game, downloads, files in archives:
        gets = count_gets(files, sizes, offsets, packs, max_range)
        groups["all"].append((gets, downloads))
        groups["train" if train else "holdout"].append((gets, downloads))
        games[str(game)].append((gets, downloads))

    def summary(rows):
        if not rows:
            return {"archives": 0}
        values = sorted(x for x, _ in rows)
        weights = sum(w for _, w in rows)
        return {
            "archives": len(rows),
            "gets_total_one_each": sum(values),
            "gets_mean": sum(values) / len(values),
            "gets_median": statistics.median(values),
            "gets_p95": values[math.ceil(0.95 * len(values)) - 1],
            "gets_mean_weighted_lifetime_downloads": (
                sum(x * w for x, w in rows) / weights if weights else None
            ),
            "lifetime_download_weight_sum": weights,
        }

    return {
        **{key: summary(rows) for key, rows in groups.items()},
        "by_game": {key: summary(rows) for key, rows in sorted(games.items())},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--sample-modulus", type=int, required=True)
    parser.add_argument("--sample-bucket", type=int, required=True)
    parser.add_argument("--pack-bytes", type=int, required=True)
    parser.add_argument("--range-bytes", type=int, required=True)
    parser.add_argument("--lookahead-chunks", type=int, required=True)
    parser.add_argument("--lookahead-bytes", type=int, required=True)
    parser.add_argument(
        "--lookahead-gap-bytes", type=int, action="append", required=True
    )
    parser.add_argument("--coaccess-neighbors", type=int, required=True)
    parser.add_argument("--exclude-game", type=int, action="append", default=[])
    parser.add_argument("--weights", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.database != "ow_optimizer_research" or not os.path.realpath(
        args.socket
    ).startswith("/tmp/ow-optimizer-research-mysql/"):
        raise RuntimeError("only the disposable local research database is supported")
    if (
        args.output.exists()
        or args.sample_modulus <= 0
        or not 0 <= args.sample_bucket < args.sample_modulus
        or min(
            args.pack_bytes,
            args.range_bytes,
            args.lookahead_chunks,
            args.lookahead_bytes,
            args.coaccess_neighbors,
        )
        <= 0
        or any(gap < 0 for gap in args.lookahead_gap_bytes)
    ):
        raise ValueError("invalid arguments or report already exists")
    started = time.monotonic()
    db = pymysql.connect(
        unix_socket=args.socket,
        user="root",
        database=args.database,
        charset="utf8mb4",
        autocommit=True,
    )
    try:
        with db.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*),COALESCE(SUM(source_bytes),0),COALESCE(SUM(chunk_occurrences),0),COALESCE(SUM(distinct_chunks),0) FROM ow_dedup_archives"
            )
            (
                snapshot_archives,
                snapshot_bytes,
                snapshot_occurrences,
                snapshot_distinct_refs,
            ) = cur.fetchone()
        snapshot = {
            "archives": snapshot_archives,
            "source_archive_bytes": int(snapshot_bytes),
            "chunk_occurrences": int(snapshot_occurrences),
            "distinct_per_archive_references": int(snapshot_distinct_refs),
        }
        weights = load_weights(args.weights)
        ids, digests, archives = read_sample(
            db, args.sample_modulus, args.sample_bucket, weights, set(args.exclude_game)
        )
        print(
            f"sampled {len(archives)} archives, {len(digests)} distinct chunks",
            flush=True,
        )
        sizes, offsets, packs, pack_bytes = read_locations(db, ids, digests)
        del ids, digests
        print("loaded physical locations", flush=True)
        scores = score_edges(archives)
        baseline = describe(archives, sizes, offsets, packs, args.range_bytes)
        baseline_lookahead = {
            str(gap): describe_lookahead(
                archives,
                sizes,
                offsets,
                packs,
                args.range_bytes,
                args.lookahead_chunks,
                args.lookahead_bytes,
                gap,
            )
            for gap in args.lookahead_gap_bytes
        }
        results = {}
        for threshold in (1, 2):
            new_packs, new_offsets, moved, made_packs, joined = propose(
                scores,
                sizes,
                offsets,
                packs,
                len(pack_bytes),
                args.pack_bytes,
                threshold,
            )
            affected = {packs[node] for node in moved}
            source_order = sorted(moved, key=lambda node: (packs[node], offsets[node]))
            repack_reads = count_gets(
                [source_order], sizes, offsets, packs, args.range_bytes
            )
            results[str(threshold)] = {
                "minimum_training_pair_count": threshold,
                "moved_chunks": len(moved),
                "moved_compressed_bytes": sum(sizes[node] for node in moved),
                "new_packs": made_packs,
                "minimum_source_range_gets_in_pack_order": repack_reads,
                "affected_original_packs": len(affected),
                "affected_original_pack_bytes": sum(pack_bytes[x] for x in affected),
                "accepted_directed_edges": joined,
                "metrics": describe(
                    archives, sizes, new_offsets, new_packs, args.range_bytes
                ),
                "lookahead": {
                    str(gap): describe_lookahead(
                        archives,
                        sizes,
                        new_offsets,
                        new_packs,
                        args.range_bytes,
                        args.lookahead_chunks,
                        args.lookahead_bytes,
                        gap,
                    )
                    for gap in args.lookahead_gap_bytes
                },
            }
            print(f"evaluated threshold {threshold}", flush=True)
        directed_edges = len(scores)
        del scores
        weighted_scores = score_edges(archives, weighted=True)
        new_packs, new_offsets, moved, made_packs, joined = propose(
            weighted_scores, sizes, offsets, packs, len(pack_bytes), args.pack_bytes, 2
        )
        affected = {packs[node] for node in moved}
        source_order = sorted(moved, key=lambda node: (packs[node], offsets[node]))
        results["directed_log_weight"] = {
            "minimum_weighted_score": 2,
            "scoring": "one plus log(1 + lifetime downloads) per occurrence",
            "moved_chunks": len(moved),
            "moved_compressed_bytes": sum(sizes[node] for node in moved),
            "new_packs": made_packs,
            "minimum_source_range_gets_in_pack_order": count_gets(
                [source_order], sizes, offsets, packs, args.range_bytes
            ),
            "affected_original_packs": len(affected),
            "affected_original_pack_bytes": sum(pack_bytes[x] for x in affected),
            "accepted_directed_edges": joined,
            "metrics": describe(
                archives, sizes, new_offsets, new_packs, args.range_bytes
            ),
            "lookahead": {
                str(gap): describe_lookahead(
                    archives,
                    sizes,
                    new_offsets,
                    new_packs,
                    args.range_bytes,
                    args.lookahead_chunks,
                    args.lookahead_bytes,
                    gap,
                )
                for gap in args.lookahead_gap_bytes
            },
        }
        del weighted_scores
        print("evaluated historical-popularity candidate", flush=True)
        coaccess = score_coaccess(archives, args.coaccess_neighbors)
        print(f"scored {len(coaccess)} nearby co-access pairs", flush=True)
        new_packs, new_offsets, moved, made_packs, joined = propose_coaccess(
            coaccess, sizes, offsets, packs, len(pack_bytes), args.pack_bytes, 2
        )
        affected = {packs[node] for node in moved}
        source_order = sorted(moved, key=lambda node: (packs[node], offsets[node]))
        results["coaccess_2"] = {
            "minimum_training_pair_count": 2,
            "moved_chunks": len(moved),
            "moved_compressed_bytes": sum(sizes[node] for node in moved),
            "new_packs": made_packs,
            "minimum_source_range_gets_in_pack_order": count_gets(
                [source_order], sizes, offsets, packs, args.range_bytes
            ),
            "affected_original_packs": len(affected),
            "affected_original_pack_bytes": sum(pack_bytes[x] for x in affected),
            "accepted_undirected_edges": joined,
            "metrics": describe(
                archives, sizes, new_offsets, new_packs, args.range_bytes
            ),
            "lookahead": {
                str(gap): describe_lookahead(
                    archives,
                    sizes,
                    new_offsets,
                    new_packs,
                    args.range_bytes,
                    args.lookahead_chunks,
                    args.lookahead_bytes,
                    gap,
                )
                for gap in args.lookahead_gap_bytes
            },
        }
        coaccess_edges = len(coaccess)
        print("evaluated nearby co-access candidate", flush=True)
        report = {
            "source": "local snapshot; historical download counts taken separately",
            "excluded_game_ids": args.exclude_game,
            "snapshot_totals": snapshot,
            "sample_modulus": args.sample_modulus,
            "sample_bucket": args.sample_bucket,
            "train_split": "stable 80/20 by archive key",
            "pack_limit_bytes": args.pack_bytes,
            "max_s3_range_bytes": args.range_bytes,
            "archives": len(archives),
            "sample_chunk_occurrences": sum(
                len(seq) for _, _, _, files in archives for seq in files
            ),
            "sample_archives_with_known_game": sum(
                1 for _, game, _, _ in archives if game is not None
            ),
            "sample_unique_chunks": len(sizes),
            "lookahead_max_chunks": args.lookahead_chunks,
            "lookahead_max_compressed_bytes": args.lookahead_bytes,
            "training_distinct_adjacent_pairs": directed_edges,
            "training_distinct_coaccess_pairs": coaccess_edges,
            "coaccess_neighbors": args.coaccess_neighbors,
            "baseline": baseline,
            "baseline_lookahead": baseline_lookahead,
            "candidates": results,
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "limitations": [
                "cold complete archive downloads; no cache, no network timing or actual S3 requests",
                "lookahead spans files, uses bounded windows, chooses the cheaper request count per archive and assumes the selected frames fit the specified compressed-byte budget; in-flight range buffers are additional",
                "only sample chunks are candidates; archives outside sample are not evaluated",
                "historical download counters are not current request frequency",
                "old packs remain until live chunks and readers are safely handled; affected bytes are not reclaimed bytes",
            ],
        }
        with args.output.open("x", encoding="utf-8") as out:
            json.dump(report, out, ensure_ascii=False, indent=2)
        print(
            json.dumps(
                {
                    "report": str(args.output),
                    "elapsed_seconds": report["elapsed_seconds"],
                }
            ),
            flush=True,
        )
    finally:
        db.close()


if __name__ == "__main__":
    main()

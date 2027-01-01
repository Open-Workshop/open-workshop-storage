"""One-time migration of paused Loader reservations. Run offline with Manager stopped."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import uuid


def binding(key, spec):
    fields = [key, spec["object_key"], spec["operation"], spec["attributes"]]
    data = json.dumps(fields, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(b"open-workshop/hot-upload-binding/v1\0" + data.encode()).hexdigest()


def migrate(args):
    def sql(statement):
        return subprocess.check_output(
            [args.mysql, "--default-character-set=utf8mb4", "-NB", args.database],
            input=statement, text=True, encoding="utf-8",
        ).splitlines()

    def snapshot():
        rows = sql(
            "SELECT upload_id,HEX(binding),HEX(CAST(spec AS CHAR CHARACTER SET utf8mb4)),"
            "state FROM ow_hot_admission WHERE state!='released' ORDER BY sequence;"
        )
        result = {}
        for row in rows:
            key, digest, body, state = row.split("\t")
            if str(uuid.UUID(key)) != key or state not in ("waiting", "reserved"):
                raise RuntimeError("Drain stored files before migration")
            spec = json.loads(bytes.fromhex(body))
            if spec["attributes"].get("upload", {}).get("storage_type") not in ("archive", "jar"):
                continue
            if binding(key, spec) != digest.lower():
                raise RuntimeError(f"Reservation identity mismatch: {key}")
            result[key] = spec
        return result

    current = snapshot()
    rollback = args.command == "rollback"
    if rollback:
        old = json.loads(args.backup.read_text(encoding="utf-8"))
    else:
        old = current
    new = json.loads(json.dumps(old))
    for key, spec in new.items():
        if spec["attributes"]["upload"].pop("mode", None) not in ("create", "replace"):
            raise RuntimeError(f"Unexpected mode or already migrated: {key}")
    source, target = (new, old) if rollback else (old, new)
    if current != source:
        raise RuntimeError("Active reservations changed. Refusing to overwrite them.")
    print(f"{args.command}: {len(current)} archive and JAR reservations")
    if args.command == "check":
        return
    if not rollback:
        with args.backup.open("x", encoding="utf-8") as file:
            json.dump(current, file)
    # A duplicate primary key aborts the transaction if a guarded update misses.
    steps = ["CREATE TEMPORARY TABLE checked (id INT PRIMARY KEY)",
             "INSERT INTO checked VALUES (0)", "START TRANSACTION"]
    for key, spec in target.items():
        encoded = json.dumps(spec).encode().hex()
        steps.extend([
            f"UPDATE ow_hot_admission SET spec=CONVERT(UNHEX('{encoded}') USING utf8mb4),"
            f"binding=UNHEX('{binding(key, spec)}'),updated_at=updated_at "
            f"WHERE upload_id='{key}' AND state IN ('waiting','reserved') "
            f"AND binding=UNHEX('{binding(key, current[key])}')",
            "INSERT INTO checked VALUES (ROW_COUNT())",
            "DELETE FROM checked WHERE id=1",
        ])
    sql(";\n".join(steps + ["COMMIT;"]))
    if snapshot() != target:
        raise RuntimeError("Post-migration verification failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check", "apply", "rollback"])
    parser.add_argument("database")
    parser.add_argument("backup", type=Path)
    parser.add_argument("--mysql", default="mysql", help="Configured MySQL CLI or wrapper")
    migrate(parser.parse_args())

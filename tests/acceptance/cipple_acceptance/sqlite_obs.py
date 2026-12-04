"""Read-only view of the candidate's contractual SQLite tables."""

from __future__ import annotations

import sqlite3
import time
import uuid
from pathlib import Path


def _uuid(blob: bytes | None) -> str:
    if isinstance(blob, bytes) and len(blob) == 16:
        return str(uuid.UUID(bytes=blob))
    if blob is None:
        return ""
    return blob.hex()


def inspect_db(path: Path) -> dict:
    uri = "file:" + path.resolve().as_posix() + "?mode=ro"
    last_error: Exception | None = None
    connection = None
    for _ in range(30):
        try:
            connection = sqlite3.connect(uri, uri=True, timeout=1)
            break
        except sqlite3.Error as error:
            last_error = error
            time.sleep(0.1)
    if connection is None:
        raise sqlite3.OperationalError(f"unable to open {path}: {last_error}")
    try:
        connection.execute("PRAGMA query_only = ON")
        messages = [
            {
                "uuid": _uuid(row[0]),
                "op": row[1],
                "log_index": row[2],
                "atomic": row[3],
                "value": row[4],
                "base": _uuid(row[5]),
            }
            for row in connection.execute(
                """
                SELECT uuid,
                       operation_type,
                       last_update,
                       atomic_operation,
                       value,
                       base_message_uuid
                FROM message
                ORDER BY last_update
                """
            )
        ]
        journal = [
            {"sequence": row[0], "uuid": _uuid(row[1]), "app": row[2], "key": row[3]}
            for row in connection.execute(
                "SELECT sequence, message_uuid, application_name, key FROM delivery_log ORDER BY sequence"
            )
        ]
    finally:
        connection.close()
    return {"messages": messages, "journal": journal}


def format_db(path: Path) -> str:
    try:
        data = inspect_db(path)
    except sqlite3.Error as error:
        return f"{path}: sqlite 读取失败: {error}"
    lines = [f"{path}"]
    for message in data["messages"]:
        rendered = dict(message)
        value = rendered["value"]
        rendered["value"] = value.decode("utf-8", "replace") if isinstance(value, bytes) else value
        lines.append(
            "  message uuid={uuid} op={op} atomic={atomic} log_index={log_index} "
            "base={base} value={value!r}".format(**rendered)
        )
    for entry in data["journal"]:
        lines.append(f"  journal seq={entry['sequence']} uuid={entry['uuid']}")
    if len(lines) == 1:
        lines.append("  (no message or journal rows)")
    return "\n".join(lines)


def journal_has(path: Path, message: uuid.UUID) -> bool:
    target = str(message)
    return any(row["uuid"] == target for row in inspect_db(path)["journal"])

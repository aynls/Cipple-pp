"""Read-only diagnostics for the current application state."""

import sqlite3
from contextlib import closing
from pathlib import Path


def format_db(path: Path) -> str:
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as connection:
            states = list(connection.execute(
                "SELECT application_name, key, modification_revision, value FROM configuration "
                "ORDER BY application_name, key"
            ))
    except sqlite3.Error as error:
        return f"{path}: sqlite 读取失败: {error}"
    return "\n".join([str(path), *(
        f"  {app!r}/{key!r} revision={rev} value={value!r}" for app, key, rev, value in states
    )])

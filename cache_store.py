"""Size-bounded sharded cache. Only persistence and maintenance threads write."""
import os
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path

_lock = threading.Lock()


def filename(root, key):
    return Path(root) / key[:2] / key[2:4] / (key + ".torrent")


def contains(root, key):
    return filename(root, key).is_file() or (Path(root) / (key + ".torrent")).is_file()


def _open(root):
    db = sqlite3.connect(Path(root)/"cache-index.sqlite3")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS entries(key TEXT PRIMARY KEY,size INTEGER,stamp REAL);
        CREATE INDEX IF NOT EXISTS oldest ON entries(stamp);
        CREATE TABLE IF NOT EXISTS totals(size INTEGER);
        INSERT INTO totals SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM totals);
        CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON entries BEGIN
          UPDATE totals SET size=size+new.size;
        END;
        CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON entries BEGIN
          UPDATE totals SET size=size-old.size;
        END;
    """)
    return db


def _trim(root, db, cutoff, budget):
    while True:
        size = db.execute("SELECT size FROM totals").fetchone()[0]
        row = db.execute("SELECT key,stamp FROM entries ORDER BY stamp LIMIT 1").fetchone()
        if not row or (size <= budget and row[1] >= cutoff):
            return
        filename(root, row[0]).unlink(missing_ok=True)
        db.execute("DELETE FROM entries WHERE key=?", (row[0],))


def write(root, key, data):
    budget = int(os.getenv("TORRENT_CACHE_MAX_BYTES", 4*1024**3))
    if not budget or len(data) > budget:
        return
    path = filename(root, key)
    path.parent.mkdir(parents=True, exist_ok=True)
    with _lock, closing(_open(root)) as db, db:
        db.execute("DELETE FROM entries WHERE key=?", (key,))
        _trim(root, db, 0, budget-len(data))
        tmp = path.with_suffix(".tmp")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
        db.execute("INSERT INTO entries VALUES(?,?,?)", (key,len(data),time.time()))


def cleanup(root, cutoff):
    if not Path(root).is_dir():
        return
    budget = int(os.getenv("TORRENT_CACHE_MAX_BYTES", 4*1024**3))
    with _lock, closing(_open(root)) as db, db:
        _trim(root, db, cutoff, budget)
    for entry in Path(root).glob("*.torrent"):
        if entry.is_file() and entry.stat().st_mtime < cutoff:
            entry.unlink(missing_ok=True)

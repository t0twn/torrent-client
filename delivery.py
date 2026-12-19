"""Bounded discovery lookup and durable, at-least-once metadata delivery."""
import json
import uuid
import logging
import os
import queue
import sqlite3
import threading
import time
from contextlib import closing

import requests
from cachetools import TTLCache


class Delivery:
    def __init__(self, endpoint, directory, metrics):
        self.base = endpoint.rstrip("/")
        self.directory = directory
        self.metrics = metrics
        self.token = os.getenv("TORRENT_CLAIM_TOKEN", "")
        self.busy = TTLCache(maxsize=8192, ttl=30)
        os.makedirs(directory, exist_ok=True)
        self.path = os.path.join(directory, "outbox.sqlite3")
        self.inbox = queue.Queue(2048)
        self.results = queue.Queue(2048)
        self.waiting = {}
        self.known = TTLCache(maxsize=65536, ttl=3600)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS pending(
                hash TEXT PRIMARY KEY, payload TEXT, data BLOB,
                attempts INTEGER DEFAULT 0, due REAL DEFAULT 0)""")
            db.execute("CREATE INDEX IF NOT EXISTS due_idx ON pending(due)")

    def start(self):
        for target in (self.lookup_loop, self.send_loop):
            threading.Thread(target=target, daemon=True).start()

    def put(self, payload, data):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT OR IGNORE INTO pending(hash,payload,data) VALUES(?,?,?)",
                       (payload["info_hash"], json.dumps(payload), data))

    def submit(self, key, priority):
        if key in self.known or key in self.busy:
            return
        if key in self.waiting:
            self.waiting[key] = max(priority, self.waiting[key])
            return
        try:
            self.inbox.put_nowait(key)
            self.waiting[key] = priority
        except queue.Full:
            self.metrics.record("lookup_drop")

    def drain(self, admit):
        for _ in range(256):
            try:
                key, known = self.results.get_nowait()
            except queue.Empty:
                break
            priority = self.waiting.pop(key)
            if known == "busy":
                self.busy[key] = True
                self.metrics.record("claim_busy")
            elif known:
                self.known[key] = True
                self.metrics.record("lookup_skip")
            else:
                admit(key, priority)

    def lookup(self, http, keys):
        marks = ",".join("?" for _ in keys)
        with closing(sqlite3.connect(self.path)) as db:
            pending = {r[0] for r in db.execute(f"SELECT hash FROM pending WHERE hash IN ({marks})", keys)}
        keys = [k for k in keys if k not in pending]
        if keys:
            try:
                response = http.post(self.base + "/exists", json={"info_hashes": keys}, timeout=4)
                response.raise_for_status()
                pending.update(set(response.json()["existing"]).intersection(keys))
            except (requests.RequestException, KeyError, TypeError, ValueError):
                self.metrics.record("lookup_error")
        return pending

    def coordinate(self, http, keys):
        if not self.token:
            return self.lookup(http, keys), set()
        # Unique per request so re-announces cannot renew a stale lease.
        try:
            response = http.post(self.base + "/claim", timeout=4, allow_redirects=False,
                                 headers={"Authorization": "Bearer " + self.token},
                                 json={"owner": uuid.uuid4().hex, "info_hashes": keys})
            response.raise_for_status()
            result = response.json()
            known = set(result["existing"])
            won = set(result["claimed"])
            if not won <= set(keys) or known & won:
                raise ValueError("inconsistent lease response")
            return known, set(keys) - known - won
        except (requests.RequestException, KeyError, ValueError, TypeError):
            self.metrics.record("lookup_error")
            return set(), set(keys)

    def lookup_loop(self):
        http = requests.Session()
        while True:
            keys = [self.inbox.get()]
            time.sleep(.05)
            for _ in range(127):
                try:
                    keys.append(self.inbox.get_nowait())
                except queue.Empty:
                    break
            try:
                if self.token:
                    with closing(sqlite3.connect(self.path)) as db:
                        marks = ",".join("?" for _ in keys)
                        pending = {r[0] for r in db.execute(
                            f"SELECT hash FROM pending WHERE hash IN ({marks})", keys)}
                else:
                    pending = set()
                remaining = [k for k in keys if k not in pending]
                known, busy = self.coordinate(http, remaining) if remaining else (set(), set())
                busy.update(pending)
            except sqlite3.Error:
                self.metrics.record("lookup_error")
                known, busy = set(), set(keys)
            for key in keys:
                self.results.put((key, "busy" if key in busy else key in known))

    def flush(self, http):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("SELECT hash,payload,data,attempts FROM pending WHERE due<=? ORDER BY due LIMIT 16",
                              (time.time(),)).fetchall()
            if not rows:
                return False
            batch = [r for r in rows if not r[3]] or rows[:1]
            try:
                if batch[0][3]:
                    response = http.post(self.base, json=json.loads(batch[0][1]), timeout=10)
                    response.raise_for_status()
                    outcome = response.json()["status"]
                    if (response.status_code, outcome) not in ((201, "created"), (200, "skipped")):
                        raise ValueError("invalid acknowledgement")
                    created = int(outcome == "created")
                else:
                    response = http.post(self.base + "/bulk", json=[json.loads(r[1]) for r in batch], timeout=10)
                    response.raise_for_status()
                    result = response.json()
                    created = result["created"]
                    if (result["status"] != "ok" or result["total"] != len(batch)
                            or not 0 <= created <= len(batch) or created + result["skipped"] != len(batch)):
                        raise ValueError("invalid bulk acknowledgement")
            except (requests.RequestException, ValueError, TypeError, KeyError):
                with db:
                    db.executemany("UPDATE pending SET attempts=attempts+1,due=? WHERE hash=?",
                                   [(time.time() + min(3600, 2 ** min(r[3]+1, 12)), r[0]) for r in batch])
                self.metrics.record("failed", len(batch))
                return True
            self.metrics.record("created", created)
            self.metrics.record("skipped", len(batch) - created)
            for key, _, data, _ in batch:
                path = os.path.join(self.directory, key + ".torrent")
                with open(path + ".tmp", "wb") as f:
                    f.write(data)
                os.replace(path + ".tmp", path)
                with db:
                    db.execute("DELETE FROM pending WHERE hash=?", (key,))
            return True

    def send_loop(self):
        http = requests.Session()
        while True:
            try:
                if not self.flush(http):
                    time.sleep(1)
            except (sqlite3.Error, OSError):
                logging.warning("outbox storage unavailable, retrying")
                time.sleep(5)


class RegionClient:
    """Publish immutable assignments without blocking the libtorrent thread."""
    def __init__(self, delivery):
        self.url = delivery.base + "/regions"
        self.token = delivery.token
        self.worker = uuid.uuid4().hex
        self.snapshot = (0, None)

    def refresh(self, http):
        start = time.monotonic()
        response = http.post(self.url, json={"worker": self.worker}, timeout=5,
                             headers={"Authorization": "Bearer " + self.token},
                             allow_redirects=False)
        response.raise_for_status()
        data = response.json()
        regions = frozenset(data["regions"])
        if not all(type(n) is int and 0 <= n < 256 for n in regions):
            raise ValueError("invalid assignment")
        self.snapshot = (start + min(90, int(data["ttl"])), regions)

    def current(self, now):
        expires, regions = self.snapshot
        return regions if now < expires else None

    def run(self):
        with requests.Session() as http:
            while True:
                try:
                    self.refresh(http)
                except (requests.RequestException, KeyError, ValueError, TypeError):
                    logging.warning("region heartbeat failed")
                time.sleep(30)

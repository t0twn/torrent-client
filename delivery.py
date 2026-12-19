"""Bounded discovery lookup and durable, at-least-once metadata delivery."""
import json
import shutil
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

            cols = {r[1] for r in db.execute("PRAGMA table_info(pending)")}
            if "state" not in cols:
                db.execute("ALTER TABLE pending ADD COLUMN state TEXT DEFAULT 'ready'")
            db.executescript("""
                CREATE INDEX IF NOT EXISTS pending_state ON pending(state,due);
                CREATE TABLE IF NOT EXISTS usage(id INTEGER PRIMARY KEY, n INTEGER, size INTEGER);
                INSERT OR IGNORE INTO usage SELECT 1,count(*),coalesce(sum(length(payload)+length(data)),0) FROM pending;
                CREATE TRIGGER IF NOT EXISTS queue_insert AFTER INSERT ON pending BEGIN
                  UPDATE usage SET n=n+1,size=size+length(new.payload)+length(new.data);
                END;
                CREATE TRIGGER IF NOT EXISTS queue_delete AFTER DELETE ON pending BEGIN
                  UPDATE usage SET n=n-1,size=size-length(old.payload)-length(old.data);
                END;
            """)
        self.limit = int(os.getenv("OUTBOX_MAX_RECORDS", 50000))
        self.byte_limit = int(os.getenv("OUTBOX_MAX_BYTES", 2**31))
        self.reserve = int(os.getenv("OUTBOX_MIN_FREE_BYTES", 2**30))
        self.max_attempts = int(os.getenv("OUTBOX_MAX_ATTEMPTS", 20))
        self.high = float(os.getenv("OUTBOX_HIGH_WATERMARK", ".8"))
        self.low = float(os.getenv("OUTBOX_LOW_WATERMARK", ".5"))
        if min(self.limit, self.byte_limit, self.max_attempts) < 1 or self.reserve < 0 or not 0 <= self.low < self.high <= 1:
            raise ValueError("invalid outbox limits")
        self.paused = False
        self.refresh_pressure()

    def refresh_pressure(self):
        with closing(sqlite3.connect(self.path)) as db:
            n, size = db.execute("SELECT n,size FROM usage").fetchone()
        load = max(n/self.limit, size/self.byte_limit)
        self.paused = (shutil.disk_usage(self.directory).free < self.reserve
                       or (load > self.low if self.paused else load >= self.high))
        return n, size

    def start(self):
        for target in (self.lookup_loop, self.send_loop):
            threading.Thread(target=target, daemon=True).start()

    def put(self, payload, data):
        encoded = json.dumps(payload)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM pending WHERE hash=?", (payload["info_hash"],)).fetchone():
                return
            n, size = db.execute("SELECT n,size FROM usage").fetchone()
            delta = len(encoded)+len(data)
            if (n >= self.limit or size+delta > self.byte_limit
                    or shutil.disk_usage(self.directory).free < self.reserve+delta):
                self.paused = True
                raise OSError("outbox capacity reached")
            db.execute("INSERT INTO pending(hash,payload,data) VALUES(?,?,?)",
                       (payload["info_hash"], encoded, data))
        self.refresh_pressure()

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

    def _send(self, db, http, batch, single):
        try:
            if single:
                response = http.post(self.base, json=json.loads(batch[0][1]), timeout=10)
                response.raise_for_status()
                result = response.json()
                if result.get("info_hash") != batch[0][0]:
                    raise ValueError("mismatched hash")
                outcome = result["status"]
                if (response.status_code, outcome) not in ((201, "created"), (200, "skipped")):
                    raise ValueError("invalid acknowledgement")
                created = int(outcome == "created")
            else:
                response = http.post(self.base + "/bulk", json=[json.loads(r[1]) for r in batch], timeout=10)
                response.raise_for_status()
                result = response.json()
                created = result["created"]
                if (type(created) is not int or type(result["skipped"]) is not int or result["status"] != "ok" or result["total"] != len(batch)
                        or not 0 <= created <= len(batch) or created + result["skipped"] != len(batch)):
                    raise ValueError("invalid bulk acknowledgement")
        except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError) as exc:
            code = getattr(getattr(exc, "response", None), "status_code", None)
            with db:
                for key, _, attempts in batch:
                    dead = single and (code in (400, 413, 422) or attempts+1 >= self.max_attempts)
                    db.execute("UPDATE pending SET attempts=attempts+1,due=?,state=? WHERE hash=?",
                               (time.time()+2**min(attempts+1,11), "dead" if dead else "ready", key))
                    if dead:
                        logging.warning("outbox item quarantined after %d attempts", attempts+1)
            self.metrics.record("failed", len(batch))
            return
        with db:
            db.executemany("UPDATE pending SET state='acked',due=0 WHERE hash=?", [(r[0],) for r in batch])
        self.metrics.record("created", created)
        self.metrics.record("skipped", len(batch)-created)

    def flush(self, http):
        self.refresh_pressure()
        with closing(sqlite3.connect(self.path)) as db:
            # Never let continuous new work hide due retries. Fetch blobs only after ACK.
            now = time.time()
            query = "SELECT hash,payload,attempts FROM pending WHERE state='ready' AND due<=? AND "
            retries = db.execute(query+"attempts>0 ORDER BY due LIMIT 4", (now,)).fetchall()
            fresh = db.execute(query+"attempts=0 ORDER BY due LIMIT ?", (now,16-len(retries))).fetchall()
            if fresh:
                self._send(db, http, fresh, False)
            for row in retries:
                self._send(db, http, [row], True)
            keys = db.execute("SELECT hash FROM pending WHERE state='acked' AND due<=? ORDER BY due LIMIT 16",
                              (time.time(),)).fetchall()
            for (key,) in keys:
                path = os.path.join(self.directory, key + ".torrent")
                try:
                    with open(path + ".tmp", "wb") as f:
                        f.write(db.execute("SELECT data FROM pending WHERE hash=?", (key,)).fetchone()[0])
                    os.replace(path + ".tmp", path)
                except OSError:
                    with db:
                        db.execute("UPDATE pending SET due=? WHERE hash=?", (time.time()+60,key))
                    logging.warning("local cache unavailable after remote ACK")
                    continue
                with db:
                    db.execute("DELETE FROM pending WHERE hash=?", (key,))
            self.refresh_pressure()
            return bool(fresh or retries or keys)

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

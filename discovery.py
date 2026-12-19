"""Single-writer BEP 51 routing history. All timestamps on disk are Unix seconds."""
import sqlite3
import time


class NodePool:
    def __init__(self, path, limit=50000, clock=time.time):
        self.clock = clock
        self.limit = max(1, limit)
        self.db = sqlite3.connect(path, timeout=.2)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS nodes(
                ip TEXT, port INTEGER, nid TEXT, region INTEGER, family INTEGER,
                first_seen REAL, last_seen REAL, sampled REAL DEFAULT 0,
                due REAL DEFAULT 0, requests INTEGER DEFAULT 0, replies INTEGER DEFAULT 0,
                failures INTEGER DEFAULT 0, samples INTEGER DEFAULT 0,
                novel INTEGER DEFAULT 0, latency REAL DEFAULT 0,
                PRIMARY KEY(ip,port));
            CREATE INDEX IF NOT EXISTS due_nodes ON nodes(due);
            CREATE INDEX IF NOT EXISTS last_seen_nodes ON nodes(last_seen);
        """)
        self.maintenance = 0
        self.commit_at = 0

    def observe(self, endpoint, nid):
        ip, port = endpoint
        stamp = self.clock()
        self.db.execute("""INSERT INTO nodes(ip,port,nid,region,family,first_seen,last_seen)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(ip,port) DO UPDATE SET
            last_seen=excluded.last_seen,nid=excluded.nid,region=excluded.region""",
            (ip, port, nid, int(nid[:2], 16), 6 if ":" in ip else 4, stamp, stamp))

    def maintain(self):
        now = self.clock()
        if now >= self.maintenance:
            self.db.execute("DELETE FROM nodes WHERE last_seen < ?", (now - 7*86400,))
            self.db.execute("""DELETE FROM nodes WHERE rowid IN (
                SELECT rowid FROM nodes ORDER BY last_seen DESC LIMIT -1 OFFSET ?)""", (self.limit,))
            self.maintenance = now + 60
        if now >= self.commit_at:
            self.db.commit()
            self.commit_at = now + 5

    def pick(self):
        row = self.db.execute("SELECT ip,port FROM nodes WHERE due<=? ORDER BY due LIMIT 1",
                              (self.clock(),)).fetchone()
        return tuple(row) if row else None

    def sent(self, ep):
        now = self.clock()
        self.db.execute("""UPDATE nodes SET sampled=?,due=?,requests=requests+1
                           WHERE ip=? AND port=?""", (now, now+3600, *ep))
        self.db.commit()

    def replied(self, ep, delay, count, novel=0, latency=0):
        now = self.clock()
        self.db.execute("""UPDATE nodes SET due=?,last_seen=?,replies=replies+1,
            failures=0,samples=samples+?,novel=novel+?,latency=? WHERE ip=? AND port=?""",
            (now+delay, now, count, novel, latency, *ep))
        self.db.commit()

    def close(self):
        self.db.commit()
        self.db.close()

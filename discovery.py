"""Single-writer BEP 51 routing history. All timestamps on disk are Unix seconds."""
import os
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
            CREATE TABLE IF NOT EXISTS coverage(
                region INTEGER PRIMARY KEY, last_visit REAL DEFAULT 0,
                visits INTEGER DEFAULT 0, replies INTEGER DEFAULT 0,
                samples INTEGER DEFAULT 0, novel INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS seen(hash TEXT PRIMARY KEY, stamp REAL);
            CREATE INDEX IF NOT EXISTS seen_stamp ON seen(stamp);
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
        self.db.executemany("INSERT OR IGNORE INTO coverage(region) VALUES(?)", ((i,) for i in range(256)))
        self.db.commit()
        self.maintenance = 0
        self.commit_at = 0
        self.turn = 0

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
            self.db.execute("DELETE FROM seen WHERE stamp<?", (now-86400,))
            self.db.execute("DELETE FROM seen WHERE rowid IN (SELECT rowid FROM seen ORDER BY stamp DESC LIMIT -1 OFFSET 250000)")
            self.maintenance = now + 60
        if now >= self.commit_at:
            self.db.commit()
            self.commit_at = now + 5

    def target(self, assigned=None):
        # Change the traversal prefix, leaving the remaining 152 bits random.
        rows = self.db.execute("SELECT region FROM coverage ORDER BY last_visit,visits,region")
        region = next(r[0] for r in rows if assigned is None or r[0] in assigned)
        self.db.execute("UPDATE coverage SET last_visit=?,visits=visits+1 WHERE region=?",
                        (self.clock(), region))
        return bytes([region]) + os.urandom(19)

    def samples(self, ep, hashes):
        # Attribute samples to the responding node, not the lookup target.
        before = self.db.total_changes
        stamp = self.clock()
        self.db.executemany("INSERT OR IGNORE INTO seen VALUES(?,?)", ((h, stamp) for h in hashes))
        novel = self.db.total_changes - before
        self.db.execute("""UPDATE coverage SET replies=replies+1,samples=samples+?,novel=novel+?
            WHERE region=(SELECT region FROM nodes WHERE ip=? AND port=?)""", (len(hashes), novel, *ep))
        return novel

    def coverage(self):
        return self.db.execute("""SELECT c.*,coalesce(n.contacts,0) AS contacts,
            coalesce(n.queried,0) AS queried FROM coverage c LEFT JOIN
            (SELECT region,count(*) AS contacts,sum(requests>0) AS queried FROM nodes GROUP BY region) n
            USING(region) ORDER BY region""").fetchall()

    def pick(self, family=None):
        # 40% quality, 30% unseen, 20% undersampled, 10% random.
        strategy = (0, 1, 2, 0, 1, 0, 2, 1, 0, 3)[self.turn % 10]
        self.turn += 1
        order = (
            """(n.replies+1.0)/(n.requests+2) * (n.novel+1.0)/(n.samples+2)
                / (1+n.failures+n.latency/10) DESC""",
            "(n.requests=0) DESC, n.first_seen",
            "c.replies, n.requests",
            "random()",
        )[strategy]
        row = self.db.execute(f"""SELECT ip,port FROM nodes n JOIN coverage c USING(region)
            WHERE n.due<=? AND (? IS NULL OR n.family=?)
            ORDER BY {order}, n.sampled LIMIT 1""", (self.clock(), family, family)).fetchone()
        return tuple(row) if row else None

    def failed(self, ep):
        self.db.execute("""UPDATE nodes SET failures=failures+1,
            due=max(due,? + min(86400,3600*(1 << min(failures,5))))
            WHERE ip=? AND port=?""", (self.clock(), *ep))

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

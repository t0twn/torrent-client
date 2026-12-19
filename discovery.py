"""Single-writer BEP 51 routing history. All timestamps on disk are Unix seconds."""
import hashlib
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
            CREATE TABLE IF NOT EXISTS cohorts(
                hour INTEGER PRIMARY KEY, created INTEGER, skipped INTEGER);
            CREATE TABLE IF NOT EXISTS hourly(
                hour INTEGER PRIMARY KEY, windows INTEGER, requests INTEGER, responses INTEGER,
                samples INTEGER, novel INTEGER, created INTEGER, skipped INTEGER, failed INTEGER,
                acquired INTEGER, timeouts INTEGER, dropped INTEGER);
            CREATE TABLE IF NOT EXISTS observations(
                hash TEXT PRIMARY KEY, first_seen_at INTEGER, last_seen_at INTEGER,
                discovery_source TEXT, announce_count INTEGER, unique_peer_count INTEGER,
                peer_tags BLOB, creation_date INTEGER, likely_recent INTEGER DEFAULT 0);
            CREATE INDEX IF NOT EXISTS observed_time ON observations(last_seen_at);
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
        if "burst" not in {r[1] for r in self.db.execute("PRAGMA table_info(observations)")}:
            self.db.execute("ALTER TABLE observations ADD COLUMN burst INTEGER DEFAULT 0")
        if "quality" not in {r[1] for r in self.db.execute("PRAGMA table_info(nodes)")}:
            self.db.execute("ALTER TABLE nodes ADD COLUMN quality REAL NOT NULL DEFAULT 0.5")
        self.db.executemany("INSERT OR IGNORE INTO coverage(region) VALUES(?)", ((i,) for i in range(256)))
        self.db.commit()
        self.maintenance = 0
        self.commit_at = 0
        self.turn = {4:0, 6:0, None:0}
        self.checked_hour = None
        self.explore = False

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
            self.db.execute("DELETE FROM observations WHERE last_seen_at<?", (now-7*86400,))
            self.db.execute("""DELETE FROM observations WHERE rowid IN (
                SELECT rowid FROM observations ORDER BY last_seen_at DESC LIMIT -1 OFFSET 250000)""")
            self.maintenance = now + 60
        if now >= self.commit_at:
            self.db.commit()
            self.commit_at = now + 5

    def observe_hash(self, key, priority, endpoint=None):
        """Record local recency, never treat first observation as proof of release."""
        now = int(self.clock())
        source = ("get_peers", "sample", "announce", "announce")[priority]
        previous = self.db.execute("SELECT * FROM observations WHERE hash=?", (key,)).fetchone()
        first = previous["first_seen_at"] if previous else now
        peers = previous["peer_tags"] if previous else b""
        if endpoint and len(peers) < 8*32:
            # Per-torrent tags cannot link an endpoint across torrents.
            tag = hashlib.blake2b(repr(endpoint).encode(), key=bytes.fromhex(key), digest_size=8).digest()
            if all(peers[i:i+8] != tag for i in range(0, len(peers), 8)):
                peers += tag
        count = len(peers)//8
        self.db.execute("""INSERT INTO observations
            (hash,first_seen_at,last_seen_at,discovery_source,announce_count,unique_peer_count,peer_tags)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(hash) DO UPDATE SET
            last_seen_at=excluded.last_seen_at,announce_count=announce_count+excluded.announce_count,
            unique_peer_count=excluded.unique_peer_count,peer_tags=excluded.peer_tags""",
            (key, first, now, source, int(priority >= 2), count, peers))
        if 0 <= now-first <= 600 and priority >= 2:
            if count >= 2:
                self.db.execute("""UPDATE observations SET burst=1,
                    likely_recent=CASE WHEN creation_date IS NULL OR creation_date BETWEEN ? AND ?
                    THEN 1 ELSE 0 END WHERE hash=?""", (now-86400,now,key))
                return 5
            return priority + 1
        return priority

    def classify(self, key, created):
        now = int(self.clock())
        row = self.db.execute("SELECT * FROM observations WHERE hash=?", (key,)).fetchone()
        if not row:
            return
        recent = not created or 0 <= now-created <= 86400
        probable = recent and row["burst"]
        self.db.execute("UPDATE observations SET creation_date=?,likely_recent=? WHERE hash=?",
                        (created or None, int(probable), key))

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

    def distance(self, endpoint, target):
        row = self.db.execute("SELECT nid,due FROM nodes WHERE ip=? AND port=?",endpoint).fetchone()
        if not row or row["due"] > self.clock():
            return None
        return int(row["nid"],16) ^ int.from_bytes(target,"big")

    def pick(self, family=None):
        # 40% quality, 30% unseen, 20% undersampled, 10% random.
        turn = self.turn[family]
        strategy = (0, 1, 2, 0, 1, 0, 2, 1, 0, 3)[turn % 10]
        if self.explore and strategy == 0:
            strategy = 2 if turn % 2 else 1
        order = (
            "n.quality DESC",
            "(n.requests=0) DESC, n.first_seen",
            "c.replies, n.requests",
            "random()",
        )[strategy]
        row = self.db.execute(f"""SELECT ip,port FROM nodes n JOIN coverage c USING(region)
            WHERE n.due<=? AND (? IS NULL OR n.family=?)
            ORDER BY {order}, n.sampled LIMIT 1""", (self.clock(), family, family)).fetchone()
        if row:
            self.turn[family] += 1
            return tuple(row)
        return None

    def failed(self, ep):
        self.db.execute("""UPDATE nodes SET failures=failures+1,quality=quality*.7,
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
            failures=0,samples=samples+?,novel=novel+?,latency=?,quality=quality*.7+? WHERE ip=? AND port=?""",
            (now+delay, now, count, novel, latency, .3*novel/max(1,count)/(1+latency/10), *ep))
        self.db.commit()

    def close(self):
        self.db.commit()
        self.db.close()

    def record_window(self, storage, scheduler, sampler):
        hour = int(self.clock() // 3600) * 3600
        requests, responses, novel, samples = sampler.window if sampler else (0, 0, 0, 0)
        self.db.execute("""INSERT INTO hourly VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(hour) DO UPDATE SET
            windows=windows+1, requests=requests+excluded.requests,
            responses=responses+excluded.responses, samples=samples+excluded.samples,
            novel=novel+excluded.novel, created=created+excluded.created,
            skipped=skipped+excluded.skipped, failed=failed+excluded.failed,
            acquired=acquired+excluded.acquired, timeouts=timeouts+excluded.timeouts,
            dropped=dropped+excluded.dropped""",
            (hour, 1, requests, responses, samples, novel, storage["created"], storage["skipped"],
             storage["failed"], scheduler["metadata_success"], scheduler["metadata_timeout"],
             scheduler["drop_queue_full"] + storage["lookup_drop"]))
        for stamp,(created,skipped) in storage.get("cohorts",{}).items():
            if stamp:
                self.db.execute("""INSERT INTO cohorts VALUES(?,?,?) ON CONFLICT(hour) DO UPDATE SET
                    created=created+excluded.created,skipped=skipped+excluded.skipped""",
                    (stamp,created,skipped))
        self.db.execute("DELETE FROM cohorts WHERE hour<=?", (hour-30*86400,))
        self.db.execute("DELETE FROM hourly WHERE hour<=?", (hour-30*86400,))
        self.db.commit()
        if sampler:
            sampler.window = [0, 0, 0, 0]
        if hour == self.checked_hour:
            return None
        self.checked_hour = hour
        return trend(self.db, hour)


def trend(db, hour):
    """Require comparable activity before calling a drop in insert yield a decline."""
    def period(start, end):
        if db.execute("SELECT 1 FROM cohorts LIMIT 1").fetchone():
            return db.execute("""SELECT count(*),sum(c.created+c.skipped),sum(c.created),sum(h.failed),sum(h.dropped)
                FROM cohorts c JOIN hourly h USING(hour) WHERE c.hour>=? AND c.hour<?""", (start,end)).fetchone()
        return db.execute("""SELECT count(*),sum(acquired),sum(created),sum(failed),sum(dropped)
            FROM hourly WHERE hour>=? AND hour<?""", (start, end)).fetchone()
    old = period(hour-86400, hour-10800)
    new = period(hour-10800, hour)
    if old[0] < 12 or new[0] < 3 or min(old[1], new[1]) < 50 or old[2] < 10:
        return "insufficient_data"
    if new[3] > new[1]*.1 or new[4] > new[1]*.25:
        return "backpressure"
    if new[2]/new[1] < .5 * old[2]/old[1]:
        return "low_yield"
    return "stable"


def report():
    import argparse
    from pathlib import Path
    from contextlib import closing
    import json
    parser = argparse.ArgumentParser(description="Local DHT discovery report (UTC hours)")
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--directory", default=os.getenv("TORRENT_DIR", "./torrent"))
    args = parser.parse_args()
    path = (Path(args.directory) / "discovery.sqlite3").resolve()
    hour = int(time.time()//3600)*3600
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("""SELECT datetime(hour,'unixepoch') AS utc,* FROM hourly
            WHERE hour>=? ORDER BY hour""", (hour-(max(1,args.hours)-1)*3600,))
        print(json.dumps(dict(trend=trend(db,hour), hourly=[dict(r) for r in rows],
            targets=db.execute("SELECT count(*) FROM coverage WHERE visits>0").fetchone()[0],
            responding_regions=db.execute("SELECT count(*) FROM coverage WHERE replies>0").fetchone()[0],
            nodes=db.execute("SELECT count(*) FROM nodes").fetchone()[0],
            likely_recent=db.execute("SELECT count(*) FROM observations WHERE likely_recent=1").fetchone()[0]),
            indent=2))


if __name__ == "__main__":
    report()

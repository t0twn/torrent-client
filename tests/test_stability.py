import unittest
from unittest.mock import Mock, patch

import app
from sniff_scheduler import Admission, SniffScheduler, SniffSchedulerConfig


class Stability(unittest.TestCase):
    def test_timeout_backoff_saturates(self):
        q = SniffScheduler(SniffSchedulerConfig(cooldown_jitter=0))
        now = 0
        for i in range(1100):
            self.assertEqual(q.on_announce("x", now=now), Admission.ADMITTED_STARTED)
            q.on_add_started("x", object(), now=now)
            now += 61
            q.tick(now=now)
            q.ack_handle_removed("x", now=now)
            self.assertEqual(q.on_announce("x", now=now), Admission.SKIP_COOLDOWN)
            now += min(3600, 30 * 2**min(i, 8))

    def test_reconcile_requires_two_confirmations(self):
        q = SniffScheduler(SniffSchedulerConfig())
        for k in ("absent", "live"):
            q.on_announce(k, now=0)
            q.on_add_torrent_called(k, now=0)
        h = object()
        self.assertFalse(q.reconcile_missing(15, lambda: {"live": h}))
        self.assertIs(q.handle_for("live"), h)
        self.assertFalse(q.reconcile_missing(19, dict))
        self.assertFalse(q.reconcile_missing(21, Mock(side_effect=RuntimeError)))
        self.assertEqual(q.reconcile_missing(22, dict), ["absent"])
        self.assertEqual(q.in_flight_count(), 1)

    def outbox(self):
        import tempfile
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        return app.Delivery("http://local/api/torrents", d.name, app.StorageMetrics())

    def test_outbox_limit_and_retry_fairness(self):
        import sqlite3
        out = self.outbox()
        out.limit = 2
        out.put({"info_hash":"a"}, b"x")
        with sqlite3.connect(out.path) as db:
            db.execute("UPDATE pending SET attempts=1")
        out.put({"info_hash":"b"}, b"x")
        self.assertTrue(out.paused)
        with self.assertRaises(OSError):
            out.put({"info_hash":"c"}, b"x")
        http = Mock()
        batch = Mock()
        batch.json.return_value = dict(created=1,skipped=0,total=1,status="ok")
        single = Mock(status_code=201)
        single.json.return_value = dict(status="created",info_hash="a")
        http.post.side_effect = [batch, single]
        out.flush(http)
        self.assertEqual(http.post.call_count, 2)
        self.assertEqual(out.refresh_pressure(), (0,0))
        self.assertFalse(out.paused)

    def test_bad_item_isolated(self):
        import requests, sqlite3
        out = self.outbox()
        out.put({"info_hash":"a"}, b"x")
        http = Mock()
        http.post.side_effect = requests.HTTPError(response=Mock(status_code=413))
        out.flush(http)
        with sqlite3.connect(out.path) as db:
            db.execute("UPDATE pending SET due=0")
        out.flush(http)
        with sqlite3.connect(out.path) as db:
            self.assertEqual(db.execute("SELECT state FROM pending").fetchone()[0], "dead")

    def test_wrong_ack_remains_pending(self):
        import sqlite3
        out = self.outbox()
        out.put({"info_hash":"a"}, b"x")
        with sqlite3.connect(out.path) as db:
            db.execute("UPDATE pending SET attempts=1")
        http = Mock()
        http.post.return_value.status_code = 200
        http.post.return_value.json.return_value = dict(status="skipped", info_hash="b")
        out.flush(http)
        self.assertEqual(out.refresh_pressure()[0],1)

    def test_preemption_and_state_indexes(self):
        q = SniffScheduler(SniffSchedulerConfig(max_queue_size=2, max_concurrent_acquisitions=1))
        for key in ("active", "old", "young"):
            q.on_announce(key, priority=0, now=0)
        self.assertEqual(q.on_announce("hot", priority=5, now=1), Admission.ADMITTED_QUEUED)
        self.assertEqual(q.diagnostics.queue_evictions,1)
        self.assertIsNone(q.state_of("young"))
        self.assertEqual(q.queued_count(),2)
        job = q.on_metadata_received("active",now=2)
        self.assertEqual((q.in_flight_count(),q.persisting_count()),(0,1))
        self.assertEqual(q.tick(now=3)[0],["hot"])
        q.enqueue_persist_result("active",True,job)
        q.drain_persist_results(now=4)
        self.assertEqual((q.in_flight_count(),q.persisting_count()),(1,0))

    def test_history_worker_drain_and_cache_quota(self):
        import tempfile, sqlite3
        with tempfile.TemporaryDirectory() as d, patch.dict("os.environ",TORRENT_CACHE_MAX_BYTES="5"):
            worker = app.HistoryWorker(d,0)
            for i in range(500):
                worker.observe_hash("ab"*20,2,None)
            worker.close()
            self.assertFalse(worker.thread.is_alive())
            with sqlite3.connect(d+"/discovery.sqlite3") as db:
                self.assertEqual(db.execute("SELECT announce_count FROM observations").fetchone()[0],500)
            for key in ("ab"*20,"bc"*20):
                app.cache_store.write(d,key,b"123")
            self.assertFalse(app.cache_store.contains(d,"ab"*20))
            self.assertTrue(app.cache_store.contains(d,"bc"*20))
            app.cache_store.cleanup(d,10**11)
            self.assertFalse(app.cache_store.contains(d,"bc"*20))

    def test_local_load_and_peer_health_are_independent(self):
        pool = app.NodePool(":memory:")
        self.addCleanup(pool.close)
        sampler = app.Sampler(15,pool)
        ep = ("8.8.8.8", 6000)
        pool.observe(ep,"aa"*20)
        for _ in range(10):
            self.assertIsNone(pool.pick(6))
            sampler.outcome(False)
        self.assertEqual(pool.turn[6],0)
        self.assertEqual(sampler.interval,15)
        pool.replied(ep,0,20,20)
        pool.failed(ep)
        self.assertLess(pool.db.execute("SELECT quality FROM nodes").fetchone()[0],.5)
        sampler.tune(None,True)
        self.assertEqual(sampler.interval,15)
        sampler.tune(None,True)
        self.assertGreater(sampler.interval,15)

    def test_closer_contact_reuses_target_and_stops(self):
        pool = app.NodePool(":memory:")
        self.addCleanup(pool.close)
        goal = bytes(20)
        pool.target = Mock(return_value=goal)
        s = app.Sampler(5,pool)
        s.hop_limit = 1
        s.refresh = 999
        s.families = [4]
        session = Mock()
        ep = ("8.8.8.8",6881)
        close = ("8.8.4.4",6881)
        pool.observe(ep,"ff"*20)
        s.tick(session,1)
        s.response([dict(endpoint=close,nid="11"*20)],(ep,60,[]),2,Mock())
        s.tick(session,6)
        self.assertEqual(session.dht_sample_infohashes.call_args.args[0], close)
        self.assertEqual(pool.target.call_count,1)
        s.response([dict(endpoint=("1.1.1.1",6881),nid="01"*20)],(close,60,[]),7,Mock())
        self.assertFalse(s.follow)

    def test_claim_only_on_promotion(self):
        out = self.outbox()
        out.token = "secret"
        q = SniffScheduler(SniffSchedulerConfig(max_concurrent_acquisitions=1))
        for k in "ab":
            q.on_announce(k, now=0, defer=True)
        promoted,_ = q.tick(now=1)
        out.enqueue_claims(promoted,1)
        action,owner,keys = out.lease_commands.get_nowait()
        self.assertEqual(keys, ["a"])
        out.lease_results.put((action,owner,keys,set(),set(keys),1))
        start = Mock()
        out.poll_leases(2,q,start)
        start.assert_called_once_with("a")
        out.poll_leases(92,q,start)
        self.assertEqual(out.lease_commands.get_nowait(),("renew",owner,keys))
        q.on_sync_add_failure("a",now=93)
        out.poll_leases(94,q,start)
        self.assertEqual(out.lease_commands.get_nowait(),("release",owner,keys))

    def test_supervisor_marks_failure(self):
        from workers import Workers
        group = Workers()
        group.start(Mock(side_effect=RuntimeError), "failed").join(1)
        self.assertTrue(group.failure.is_set())
        group.close()

    def test_ack_is_not_replayed_on_cache_error(self):
        out = self.outbox()
        out.put({"info_hash":"ab"*20},b"abc")
        http = Mock()
        http.post.return_value.json.return_value = dict(status="ok",created=1,skipped=0,total=1)
        with patch.object(app.cache_store,"write",side_effect=OSError):
            out.flush(http)
        out.flush(http)
        self.assertEqual(http.post.call_count,1)
        window = out.metrics.consume(with_cohorts=True)
        self.assertEqual(list(window["cohorts"].values()),[[1,0]])

    def test_sigterm_drains_real_metadata(self):
        import os, subprocess, sys, tempfile, sqlite3
        if os.name != "posix":
            self.skipTest("POSIX signal semantics")
        code = """
import app, os, signal, libtorrent as lt
original = app.init_settings
app.init_settings = lambda: dict(original(),enable_ip_notifier=False,enable_lsd=False,
                                 enable_natpmp=False,enable_upnp=False,dht_bootstrap_nodes="")
app.Delivery.send_loop = lambda self: app.workers.stopping.wait(30)
def enqueue():
    for i in range(20):
        ti = lt.torrent_info({b'info':{b'name':str(i).encode(), b'length':1,
                                  b'piece length':16384, b'pieces':b'x'*20}})
        app.METADATA_QUEUE.put((ti, str(ti.info_hashes().v1),0))
    os.kill(os.getpid(),signal.SIGTERM)
app.check_status = enqueue
app.main()
"""
        with tempfile.TemporaryDirectory() as d:
            env = dict(os.environ, TORRENT_DIR=d, MANAGEMENT_PORT="0", TORRENT_CLAIM_TOKEN="",
                       TORRENT_STORAGE_ENDPOINT="http://127.0.0.1:1/api/torrents",
                       OUTBOX_MIN_FREE_BYTES="0", PYTHONPATH=os.path.dirname(app.__file__)+os.pathsep+os.getenv("PYTHONPATH",""))
            r = subprocess.run([sys.executable,"-c",code,"--listen-interface","127.0.0.1","--port","0"],
                               cwd=d,env=env,capture_output=True,text=True,timeout=20)
            self.assertEqual(r.returncode,0,r.stderr[-1000:])
            with sqlite3.connect(d+"/outbox.sqlite3") as db:
                self.assertEqual(db.execute("SELECT count(*) FROM pending").fetchone()[0],20)
            with sqlite3.connect(d+"/discovery.sqlite3") as db:
                self.assertGreater(db.execute("SELECT sum(windows) FROM hourly").fetchone()[0],0)

    def test_day_offline_then_restart(self):
        import sqlite3
        import requests
        out = self.outbox()
        key = "ac"*20
        http = Mock()
        http.post.side_effect = requests.ConnectionError()
        epoch = 1800000000
        with patch("delivery.time.time", return_value=epoch) as clock:
            out.put({"info_hash":key}, b"metadata")
            for minute in range(0, 1440, 5):
                clock.return_value = epoch + minute*60
                out.flush(http)
            self.assertGreater(http.post.call_count, out.max_attempts)
            with sqlite3.connect(out.path) as db:
                self.assertEqual(db.execute("SELECT state FROM pending").fetchone()[0], "ready")
            out = app.Delivery(out.base, out.directory, app.StorageMetrics())
            clock.return_value += 3600
            http.post.side_effect = None
            http.post.return_value.status_code = 201
            http.post.return_value.json.return_value = dict(status="created", info_hash=key)
            out.flush(http)
            self.assertEqual(out.refresh_pressure(), (0,0))
            self.assertEqual(out.metrics.consume(with_cohorts=True)["cohorts"], {epoch:[1,0]})

    def test_disk_reserve(self):
        out = self.outbox()
        with patch("delivery.shutil.disk_usage", return_value=Mock(free=out.reserve-1)):
            with self.assertRaises(OSError):
                out.put({"info_hash":"ab"*20}, b"data")
            self.assertTrue(out.paused)
        self.assertEqual(out.refresh_pressure(), (0,0))
        self.assertFalse(out.paused)

    def test_failed_native_add_does_not_abort_promotions(self):
        q = SniffScheduler(SniffSchedulerConfig())
        with patch.object(app, "SNIFF_SCHEDULER", q), patch.object(
                app, "add_torrent", side_effect=[RuntimeError(), True]) as add:
            for key in ("a", "b"):
                q.on_announce(key)
                app._start_sniff_acquisition(key)
        self.assertEqual(add.call_count, 2)
        self.assertEqual(q.in_flight_count(), 1)
        self.assertTrue(q.is_active_owner("b"))

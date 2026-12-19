import socket
import time
import unittest
from unittest.mock import Mock, patch

import libtorrent as lt
import app


class Discovery(unittest.TestCase):
    def test_local_ids(self):
        session = Mock()
        session.save_state.return_value = {b"dht state": {b"node-id": [b"a"*24, b"b"*36, b"?"]}}
        app.Sampler(15).tick(session, 1)
        self.assertEqual([str(c.args[0]) for c in session.dht_live_nodes.call_args_list],
                         ["61"*20, "62"*20])

    def test_real_udp_traversal(self):
        # A private isolated responder is the only allowed test endpoint.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as node:
            node.bind(("127.0.0.1", 0))
            node.settimeout(.03)
            session = lt.session(dict(enable_ip_notifier=False, enable_dht=True,
                enable_lsd=False, enable_upnp=False, enable_natpmp=False,
                dht_bootstrap_nodes="", listen_interfaces="127.0.0.1:0",
                alert_mask=0x7fffffff))
            session.add_dht_node(node.getsockname())
            pool = app.NodePool(":memory:")
            self.addCleanup(pool.close)
            sampler = app.Sampler(15, pool)
            queries = []
            with patch.object(app, "discover") as found, patch.object(
                    app, "public_endpoint", side_effect=lambda *ep: ep if ep == node.getsockname() else None):
                for i in range(120):
                    try:
                        data, address = node.recvfrom(4096)
                    except socket.timeout:
                        pass
                    else:
                        pkt = lt.bdecode(data)
                        queries.append(pkt[b"q"])
                        node.sendto(lt.bencode({b"y": b"r", b"t": pkt[b"t"], b"r": {
                            b"id": b"q"*20, b"nodes": b"", b"interval": 120,
                            b"num": 1, b"samples": b"x"*20}}), address)
                    now = i * 2
                    for alert in session.pop_alerts():
                        sampler.receive(alert, now)
                    if found.called:
                        break
                    sampler.tick(session, now)
            self.assertIn(b"sample_infohashes", queries)
            found.assert_called_once_with("78"*20, 1)

    def test_persistent_pool(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            now = [10000]
            pool = app.NodePool(d+"/db", 2, lambda: now[0])
            for i in range(3):
                now[0] += 1
                pool.observe(("8.8.8.8", 6000+i), "ab"*20)
            pool.maintain()
            self.assertEqual(pool.db.execute("SELECT count(*) FROM nodes").fetchone()[0], 2)
            ep = pool.pick()
            pool.sent(ep)
            pool.replied(ep, 600, 5)
            pool.close()
            pool = app.NodePool(d+"/db", 2, lambda: now[0])
            self.assertNotEqual(pool.pick(), ep)
            now[0] += 8*86400
            pool.maintain()
            self.assertIsNone(pool.pick())
            pool.close()

    def test_complete_keyspace_and_attribution(self):
        pool = app.NodePool(":memory:")
        self.addCleanup(pool.close)
        self.assertEqual({pool.target()[0] for _ in range(256)}, set(range(256)))
        ep = ("8.8.8.8", 6881)
        pool.observe(ep, "ef"*20)
        pool.sent(ep)
        self.assertEqual(pool.samples(ep, ["a", "a", "b"]), 2)
        self.assertEqual(pool.samples(ep, ["a"]), 0)
        stats = pool.coverage()[239]
        self.assertEqual((stats["samples"], stats["novel"], stats["queried"]), (4, 2, 1))

    def test_quality_timeout_and_adaptive_limits(self):
        pool = app.NodePool(":memory:", clock=lambda: 10000)
        self.addCleanup(pool.close)
        ep = ("8.8.8.8", 6000)
        other = ("8.8.4.4", 6000)
        for address, unique in ((ep, 10), (other, 0)):
            pool.observe(address, "ab"*20)
            pool.sent(address)
            pool.replied(address, 0, 10, unique)
        self.assertEqual(pool.pick(), ep)
        s = app.Sampler(15, pool)
        s.max_pending = 1
        session = Mock()
        session.save_state.return_value = {b"dht state": {b"node-id": [b"a"*24]}}
        s.tick(session, 0)
        s.tick(session, 16)
        self.assertEqual(len(s.pending), 1)
        self.assertEqual(session.dht_sample_infohashes.call_count, 1)
        s.tick(session, 21)
        self.assertEqual(s.timeouts, 1)
        for _ in range(99):
            s.outcome(False)
        # Peer failures alone must not throttle unrelated nodes.
        self.assertEqual(s.interval, 15)
        for _ in range(150):
            s.outcome(True, 2)
        self.assertEqual(s.interval, 5)

    def test_ipv4_ipv6_isolation(self):
        pool = app.NodePool(":memory:")
        self.addCleanup(pool.close)
        for ip in ("8.8.8.8", "2606:4700:4700::1111"):
            pool.observe((ip, 6881), "ab"*20)
        s = app.Sampler(5, pool)
        session = Mock()
        session.save_state.return_value = {b"dht state": {b"node-id": [b"a"*24, b"b"*36]}}
        s.tick(session, 0)
        s.tick(session, 6)
        self.assertEqual([s.health[f]["sent"] for f in (4, 6)], [1, 1])
        self.assertEqual(len(s.pending), 2)

    @unittest.skipUnless(socket.has_ipv6, "no IPv6 stack")
    def test_real_dual_stack_ids(self):
        session = lt.session(dict(enable_ip_notifier=False, enable_dht=True,
            enable_lsd=False, enable_upnp=False, enable_natpmp=False,
            dht_bootstrap_nodes="", listen_interfaces="127.0.0.1:0,[::1]:0"))
        s = app.Sampler(15)
        for i in range(20):
            time.sleep(.03)
            s.tick(session, i*61)
            if s.families == [4, 6]:
                break
        self.assertEqual(s.families, [4, 6])

    def test_region_client_expiry_and_targets(self):
        pool = app.NodePool(":memory:")
        self.addCleanup(pool.close)
        region = app.RegionClient(Mock(base="https://example.invalid", token="secret"))
        http = Mock()
        http.post.return_value.json.return_value = dict(regions=[42, 201], ttl=90)
        with patch("delivery.time.monotonic", return_value=100):
            region.refresh(http)
        self.assertEqual({pool.target(region.current(120))[0] for _ in range(10)}, {42,201})
        self.assertIsNone(region.current(191))
        self.assertFalse(http.post.call_args.kwargs["allow_redirects"])

    def test_recent_release_is_a_heuristic(self):
        now = [200000]
        pool = app.NodePool(":memory:", clock=lambda: now[0])
        self.addCleanup(pool.close)
        key = "aa"*20
        pool.observe_hash(key, 1)
        for _ in range(3):
            pool.observe_hash(key, 3, ("8.8.8.8", 6881))
        self.assertEqual(pool.observe_hash(key, 3, ("8.8.4.4", 6881)), 5)
        for created, expected in [(0,0), (1,0), (200010,0), (199900,1)]:
            pool.classify(key, created)
            row = pool.db.execute("SELECT * FROM observations").fetchone()
            self.assertEqual(row["likely_recent"], expected)
            self.assertEqual((row["discovery_source"],row["announce_count"],row["unique_peer_count"]),
                             ("sample",4,2))
        now[0] += 700
        self.assertEqual(pool.observe_hash(key, 3), 3)

    def test_monthly_history_decline_and_recovery(self):
        import discovery
        hour = [0]
        pool = app.NodePool(":memory:", clock=lambda: hour[0]*3600)
        self.addCleanup(pool.close)
        sampler = app.Sampler(15, pool)
        stats = dict(metadata_success=100, metadata_timeout=1, drop_queue_full=0)
        for i in range(32*24):
            hour[0] = i
            storage = dict(created=5 if i>=32*24-3 else 80, skipped=0, failed=0, lookup_drop=0)
            pool.record_window(storage, stats, sampler)
        self.assertEqual(pool.db.execute("SELECT count(*) FROM hourly").fetchone()[0], 720)
        state = discovery.trend(pool.db, 32*86400)
        self.assertEqual(state, "low_yield")
        sampler.tune(state, False)
        self.assertTrue(pool.explore)
        for _ in range(10):
            sampler.tune(None, True)
        self.assertEqual(sampler.interval, 60)
        for _ in range(10):
            sampler.tune("stable", False)
        self.assertFalse(pool.explore)
        self.assertEqual(sampler.interval, 15)
        sampler.auto = False
        sampler.tune("low_yield", True)
        self.assertEqual(sampler.interval, 15)

    def test_sqlite_fault_keeps_passive_discovery(self):
        import sqlite3
        db = Mock()
        db.observe_hash.side_effect = sqlite3.OperationalError("disk full")
        with patch.object(app, "HISTORY", db), patch.object(app, "HISTORY_RETRY", 0), \
                patch.object(app, "DELIVERY", None), patch.object(app, "admit") as admit:
            app.discover("ab"*20, 2)
            app.discover("bc"*20, 1)
            self.assertEqual(admit.call_count, 2)
            self.assertEqual(db.observe_hash.call_count, 1)
            db.db.rollback.assert_called_once()

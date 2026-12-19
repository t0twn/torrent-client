import hashlib
import os
import tempfile
import time
import unittest
from unittest.mock import patch

import libtorrent as lt

import app
from sniff_scheduler import SniffScheduler, SniffSchedulerConfig


class PipelineTests(unittest.TestCase):
    def test_real_libtorrent_alerts(self):
        with tempfile.TemporaryDirectory() as path:
            session = lt.session(dict(enable_dht=False, enable_lsd=False,
                enable_upnp=False, enable_natpmp=False, listen_interfaces="127.0.0.1:0",
                alert_mask=0x7fffffff))
            data = lt.bencode({b'name': b'test', b'length': 1, b'piece length': 16384,
                               b'pieces': hashlib.sha1(b'x').digest()})
            key = hashlib.sha1(data).hexdigest()
            params = lt.parse_magnet_uri('magnet:?xt=urn:btih:' + key)
            params.save_path = path
            params.flags |= lt.torrent_flags.upload_mode | lt.torrent_flags.paused
            q = SniffScheduler(SniffSchedulerConfig())
            q.on_announce(key)
            session.async_add_torrent(params)
            for _ in range(200):
                time.sleep(.01)
                for alert in session.pop_alerts():
                    if isinstance(alert, lt.add_torrent_alert):
                        handle = alert.handle
                        self.assertTrue(q.on_add_started(key, handle))
                        handle.set_metadata(data)
                    if isinstance(alert, lt.metadata_received_alert):
                        self.assertEqual(handle, alert.handle)
                        self.assertTrue(q.on_metadata_received(key, alert.handle))
                        self.assertEqual(q.in_flight_count(), 0)
                        session.remove_torrent(handle)
                        self.assertNotEqual(handle, session.add_torrent(params))
                        return
            self.fail("missing metadata alert")

    def test_failed_storage_does_not_cache(self):
        with tempfile.TemporaryDirectory() as path, patch.object(app, "TORRENT_DIR", path), \
                patch.object(lt, "create_torrent"), patch.object(app, "save_torrent_db_object", return_value=None):
            self.assertFalse(app.persist_torrent_metadata(None, "abc"))
            self.assertFalse(os.listdir(path))

    def test_metrics_reset(self):
        m = app.StorageMetrics()
        m.record("created", 3)
        m.record("skipped")
        m.record(None)
        self.assertEqual(m.consume(), dict(created=3, skipped=1, failed=1, lookup_skip=0, lookup_error=0, claim_busy=0, lookup_drop=0, duplicate_ratio=.25))
        self.assertEqual(m.consume()["created"], 0)
        q = SniffScheduler(SniffSchedulerConfig())
        q.on_announce("a", now=1)
        q.on_metadata_received("a", now=3)
        self.assertEqual(q.diagnostics.consume()["avg_acquisition_ms"], 2000)
        self.assertEqual(q.diagnostics.consume()["avg_acquisition_ms"], 0)

    def test_priority(self):
        q = SniffScheduler(SniffSchedulerConfig(max_concurrent_acquisitions=1))
        q.on_announce("first", now=0)
        q.on_announce("low", priority=1, now=1)
        q.on_announce("high", priority=3, now=2)
        q.on_sync_add_failure("first", now=3)
        self.assertEqual(q.tick(now=4)[0], ["high"])

    def test_incoming_sources(self):
        from types import SimpleNamespace
        class Announce:
            info_hash = "c" * 40
            ip = "8.8.8.8"
            port = 6881

        class Lookup:
            info_hash = "d" * 40

        with patch.object(app, "OPTIONS", SimpleNamespace(download_mode=0), create=True), \
                patch.object(app, "discover") as discover, \
                patch.object(lt, "dht_announce_alert", Announce), \
                patch.object(lt, "dht_get_peers_alert", Lookup):
            app.handle_alert_announce_peer(Announce())
            discover.assert_called_with(Announce.info_hash, 3, (Announce.ip, Announce.port))
            self.assertEqual(app.PEERS.pop(Announce.info_hash), (("8.8.8.8", 6881),))
            app.handle_alert_announce_peer(Lookup())
            discover.assert_called_with(Lookup.info_hash, 0)
        for ip in ("127.0.0.1", "192.168.0.1", "::1", "ff02::1", "invalid"):
            self.assertIsNone(app.public_endpoint(ip, 80))

    def test_retry_across_restart(self):
        import sqlite3
        from unittest.mock import Mock
        from requests import Timeout

        with tempfile.TemporaryDirectory() as path:
            m = app.StorageMetrics()
            out = app.Delivery("https://example.invalid/api/torrents", path, m)
            key = "e"*40
            out.put(dict(info_hash=key), b"torrent")
            http = Mock()
            http.post.side_effect = Timeout()
            self.assertTrue(out.flush(http))
            self.assertFalse(os.path.exists(os.path.join(path, key+".torrent")))
            out = app.Delivery(out.base, path, m)
            self.assertEqual(out.lookup(http, [key]), {key})
            self.assertFalse(out.flush(http))
            with sqlite3.connect(out.path) as db:
                db.execute("UPDATE pending SET due=0")
            http.post.side_effect = None
            http.post.return_value.status_code = 201
            http.post.return_value.json.return_value = dict(status="created", info_hash=key)
            self.assertTrue(out.flush(http))
            self.assertFalse(out.flush(http))
            self.assertTrue(os.path.exists(os.path.join(path, key+".torrent")))
            self.assertEqual(m.consume()["created"], 1)

    def test_sample_cooldown_and_routing(self):
        from unittest.mock import Mock
        class Live:
            nodes = [{"endpoint": ("8.8.8.8", 6881)}, {"endpoint": ("127.0.0.1", 1234)}]

        class Sample:
            nodes = []
            endpoint = ("8.8.8.8", 6881)
            interval = 600
            samples = [lt.sha1_hash(b"a"*20)]

        with patch.object(lt, "dht_live_nodes_alert", Live), \
                patch.object(lt, "dht_sample_infohashes_alert", Sample), \
                patch.object(app, "discover") as discover:
            s = app.Sampler(15)
            session = Mock()
            session.save_state.return_value = {}
            s.receive(Live(), 0)
            s.tick(session, 1)
            self.assertEqual(session.dht_sample_infohashes.call_args.args[0], Sample.endpoint)
            s.receive(Sample(), 2)
            discover.assert_called_once_with("61"*20, 1)
            s.receive(Live(), 300)
            s.tick(session, 301)
            self.assertEqual(session.dht_sample_infohashes.call_count, 1)
            s.receive(Live(), 603)
            s.tick(session, 604)
            self.assertEqual(session.dht_sample_infohashes.call_count, 2)

    @patch.dict(os.environ, {"TORRENT_CLAIM_TOKEN": "secret"})
    def test_coordination_fails_closed(self):
        from unittest.mock import Mock
        from requests import Timeout
        with tempfile.TemporaryDirectory() as path:
            out = app.Delivery("https://example.invalid/api/torrents", path, app.StorageMetrics())
            http = Mock()
            keys = ["a"*40, "b"*40, "c"*40]
            http.post.return_value.json.return_value = dict(existing=keys[:1], claimed=keys[1:2])
            self.assertEqual(out.coordinate(http, keys), ({keys[0]}, {keys[2]}))
            http.post.side_effect = Timeout()
            self.assertEqual(out.coordinate(http, keys), (set(), set(keys)))

    def test_libtorrent_capacity(self):
        from types import SimpleNamespace
        options = SimpleNamespace(enable_dht=True, listen_interface="127.0.0.1", port=0,
                                  max_download_rate=0, max_upload_rate=0, outgoing_interface="",
                                  proxy_host="", download_mode=False)
        with patch.object(app, "OPTIONS", options, create=True), patch.dict(os.environ, SNIFF_MAX_IN_FLIGHT="12"):
            self.assertEqual(app.init_settings()["active_downloads"], 12)
            options.download_mode = True
            self.assertNotIn("active_downloads", app.init_settings())

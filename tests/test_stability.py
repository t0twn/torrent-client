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

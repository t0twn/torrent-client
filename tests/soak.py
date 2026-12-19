"""Run with PYTHONPATH=. python tests/soak.py 90 on Linux. No public DHT."""
import os
import resource
import sys
import tempfile
import time

import app
from sniff_scheduler import Admission, SniffScheduler, SniffSchedulerConfig


def run(seconds):
    config = SniffSchedulerConfig(max_queue_size=128)
    scheduler = SniffScheduler(config)
    start = time.monotonic()
    rounds = 0
    with tempfile.TemporaryDirectory() as directory:
        history = app.HistoryWorker(directory, 0)
        try:
            while time.monotonic() - start < seconds:
                now = rounds * 2
                for i in range(32):
                    key = f"{rounds*32+i:040x}"
                    history.observe_hash(key, 2, ("8.8.8.8", 6881))
                    if scheduler.on_announce(key, now=now, priority=i%5) == Admission.ADMITTED_STARTED:
                        scheduler.on_add_started(key, object(), now=now)
                starts, removals = scheduler.tick(now=now)
                for key in starts:
                    scheduler.on_add_started(key, object(), now=now)
                for key, handle in removals:
                    scheduler.ack_handle_removed(key, now=now)
                assert scheduler.queued_count() <= config.max_queue_size
                assert scheduler.in_flight_count() <= config.max_concurrent_acquisitions
                assert scheduler.candidate_count() <= config.max_candidates
                assert history.thread.is_alive()
                if rounds % 1000 == 0:
                    print(rounds, "rss_peak_kib", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                          "fds", len(os.listdir("/proc/self/fd")), "drops", history.drops, flush=True)
                rounds += 1
                time.sleep(.01)
        finally:
            history.close()
        assert not history.thread.is_alive()
        assert scheduler.diagnostics.metadata_timeout > 16
        print("seconds", time.monotonic()-start, "events", rounds*32, "drops", history.drops)


if __name__ == "__main__":
    run(int(sys.argv[1]))

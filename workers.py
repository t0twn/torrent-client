"""Watch worker progress. A failed worker triggers a drained process restart."""
import logging
import threading
import time


class Workers:
    def __init__(self):
        self.threads = []
        self.stopping = threading.Event()
        self.failure = threading.Event()
        self.beats = {}
        self.last_report = 0

    def beat(self):
        self.beats[threading.current_thread().name] = time.monotonic()

    def start(self, target, name=None, stop=None):
        name = name or target.__name__
        def guarded():
            self.beat()
            try:
                target()
            except Exception as exc:
                logging.error("worker=%s failure=%s",name,type(exc).__name__)
                self.failure.set()
            finally:
                if not self.stopping.is_set() and not (stop and stop.is_set()):
                    self.failure.set()
        thread = threading.Thread(target=guarded, name=name, daemon=True)
        if stop is None:  # Independently drained workers are joined by their owner.
            self.threads.append(thread)
        thread.start()
        return thread

    def healthy(self, now):
        ages = {k: max(0,int(now-v)) for k,v in self.beats.copy().items()}
        if now-self.last_report >= 60:
            logging.info("worker-heartbeats seconds=%s", ages)
            self.last_report = now
        if any(age > 120 for age in ages.values()):
            logging.error("worker heartbeat overdue: %s", ages)
            self.failure.set()
        return not self.failure.is_set()

    def close(self, timeout=12):
        self.stopping.set()
        deadline = time.monotonic()+timeout
        for thread in self.threads:
            thread.join(max(0,deadline-time.monotonic()))
            if thread.is_alive():
                logging.warning("worker shutdown deadline reached: %s", thread.name)


workers = Workers()

import logging
import random
import threading
import time

log = logging.getLogger("hookcatcher.worker")


def backoff_delay(attempt: int, base: float, cap: float) -> float:
    """Exponential backoff with jitter: between half and all of base * 2^(attempt-1)."""
    delay = min(cap, base * 2 ** (attempt - 1))
    return random.uniform(delay / 2, delay)


class Worker:
    def __init__(self, db, settings, handler):
        self.db, self.settings, self.handler = db, settings, handler
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread = None

    def run_once(self) -> bool:
        """Process at most one due event. Returns False if nothing was due."""
        event = self.db.claim_next()
        if event is None:
            return False
        try:
            self.handler(event)
        except Exception as exc:
            error = self.settings.redact(f"{type(exc).__name__}: {exc}")[:500]
            if event["attempt_count"] >= self.settings.max_attempts:
                self.db.finish(event, "DEAD", error)
            else:
                delay = backoff_delay(event["attempt_count"], self.settings.backoff_base,
                                      self.settings.backoff_max)
                self.db.finish(event, "FAILED", error, time.time() + delay)
            log.warning("event id=%s attempt=%s failed: %s",
                        event["id"], event["attempt_count"], error)
        else:
            self.db.finish(event, "DONE")
        return True

    def _loop(self):
        while not self._stop.is_set():
            try:
                busy = self.run_once()
            except Exception as exc:  # e.g. database locked: keep the worker alive
                log.error("worker error: %s", type(exc).__name__)
                busy = False
                self._stop.wait(1)
            if not busy:
                self._wake.wait(0.2)
                self._wake.clear()

    def start(self):
        self.db.recover(self.settings.max_attempts)
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def notify(self):
        self._wake.set()

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._thread:
            self._thread.join(timeout=5)

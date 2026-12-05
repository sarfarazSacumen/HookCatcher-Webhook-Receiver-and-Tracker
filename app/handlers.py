"""Business logic for an event. Replace with real work; raise an exception to retry.

Handlers should be idempotent: after a crash mid-run, an event runs again.
"""
import json
import logging

log = logging.getLogger("hookcatcher.handler")


def default_handler(event: dict) -> None:
    payload = json.loads(event["payload"])
    # Demo switch: {"fail_times": 2} fails the first two attempts.
    if event["attempt_count"] <= int(payload.get("fail_times", 0)):
        raise RuntimeError("simulated failure")
    log.info("handled event id=%s type=%s", event["id"], event["event_type"])

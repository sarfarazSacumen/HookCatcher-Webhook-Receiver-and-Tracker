import hashlib
import hmac
import json
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app

SECRET = "test-secret-value"
TOKEN = "test-gitlab-token"


@pytest.fixture
def make(tmp_path):
    def _make(handler=lambda e: None, **overrides):
        options = dict(github_secret=SECRET, gitlab_token=TOKEN,
                       db_path=str(tmp_path / "t.db"), max_attempts=3,
                       backoff_base=0, backoff_max=0)
        options.update(overrides)
        app = create_app(Settings(**options), handler=handler, start_worker=False)
        return TestClient(app), app.state.worker
    return _make


def send(client, delivery="d-1", body=None, signed=None, repo="a/b"):
    body = body or json.dumps({"repository": {"full_name": repo}}).encode()
    sig = hmac.new(SECRET.encode(), signed or body, hashlib.sha256).hexdigest()
    return client.post("/webhooks/github", content=body, headers={
        "X-Hub-Signature-256": f"sha256={sig}", "X-GitHub-Delivery": delivery,
        "X-GitHub-Event": "push"})


def drain(worker):
    while worker.run_once():
        pass


def test_valid_signature_and_one_changed_byte(make):
    client, _ = make()
    body = b'{"n": 1}'
    assert send(client, body=body).status_code == 202
    assert send(client, "d-2", body=b'{"n": 2}', signed=body).status_code == 401


def test_raw_bytes_are_what_is_verified(make):
    client, _ = make()
    original = b'{"a":   1,\n "b":"x"}'
    reserialised = json.dumps(json.loads(original)).encode()
    assert send(client, body=original).status_code == 202
    assert send(client, "d-2", body=original, signed=reserialised).status_code == 401


def test_duplicate_runs_once(make):
    runs = []
    client, worker = make(handler=runs.append)
    first, second = send(client), send(client)
    drain(worker)
    assert (first.status_code, second.status_code) == (202, 202)
    assert second.json()["duplicate"] is True
    assert len(runs) == 1


def test_fails_twice_then_done(make):
    def flaky(event):
        if event["attempt_count"] < 3:
            raise RuntimeError("boom")
    client, worker = make(handler=flaky)
    event_id = send(client).json()["id"]
    drain(worker)
    event = client.get(f"/events/{event_id}").json()
    assert event["status"] == "DONE"
    assert [a["success"] for a in event["attempts"]] == [0, 0, 1]


def test_dead_then_replay(make):
    broken = [True]

    def handler(event):
        if broken[0]:
            raise RuntimeError(f"bad {SECRET}")
    client, worker = make(handler=handler)
    event_id = send(client).json()["id"]
    drain(worker)
    event = client.get(f"/events/{event_id}").json()
    assert event["status"] == "DEAD" and len(event["attempts"]) == 3
    assert SECRET not in json.dumps(event)
    assert client.get("/metrics").json()["dead"] == 1
    broken[0] = False
    assert client.post(f"/events/{event_id}/replay").status_code == 202
    drain(worker)
    event = client.get(f"/events/{event_id}").json()
    assert event["status"] == "DONE" and len(event["attempts"]) == 4
    assert client.post(f"/events/{event_id}/replay").status_code == 409


def test_backoff_blocks_later_event_of_same_repo_only(make):
    seen = []

    def handler(event):
        seen.append(event["delivery_id"])
        if event["delivery_id"] == "d-1":
            raise RuntimeError("boom")
    client, worker = make(handler=handler, backoff_base=60, backoff_max=60)
    send(client, "d-1", repo="a/one")
    send(client, "d-2", repo="a/one")
    send(client, "d-3", repo="a/two")
    drain(worker)
    assert seen == ["d-1", "d-3"]
    assert len(client.get("/events?status=RECEIVED").json()) == 1


def test_recovery_after_crash(make):
    client, worker = make()
    event_id = send(client).json()["id"]
    worker.db.claim_next()  # simulate dying mid-run
    worker.db.recover(3)
    drain(worker)
    assert client.get(f"/events/{event_id}").json()["status"] == "DONE"


def test_gitlab_token(make):
    client, _ = make()
    headers = {"X-Gitlab-Token": TOKEN, "Idempotency-Key": "g-1"}
    assert client.post("/webhooks/gitlab", content=b"{}", headers=headers).status_code == 202
    headers["X-Gitlab-Token"] = "wrong"
    assert client.post("/webhooks/gitlab", content=b"{}", headers=headers).status_code == 401


def test_rate_limit(make):
    client, _ = make(rate_limit_per_minute=2)
    assert [send(client, f"d-{i}").status_code for i in range(3)] == [202, 202, 429]


def test_background_worker(tmp_path):
    app = create_app(Settings(github_secret=SECRET, db_path=str(tmp_path / "w.db")))
    with TestClient(app) as client:
        event_id = send(client).json()["id"]
        for _ in range(50):
            if client.get(f"/events/{event_id}").json()["status"] == "DONE":
                break
            time.sleep(0.1)
        assert client.get(f"/events/{event_id}").json()["status"] == "DONE"

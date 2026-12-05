"""Send a signed GitHub-style webhook: python scripts/send.py <delivery-id> [fail_times]"""
import hashlib
import hmac
import json
import os
import sys

import httpx

secret = os.environ["GITHUB_WEBHOOK_SECRET"]
delivery = sys.argv[1] if len(sys.argv) > 1 else "d-1"
fails = int(sys.argv[2]) if len(sys.argv) > 2 else 0
body = json.dumps({"repository": {"full_name": "demo/shop"}, "fail_times": fails}).encode()
signature = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
r = httpx.post("http://127.0.0.1:8000/webhooks/github", content=body, headers={
    "X-Hub-Signature-256": signature, "X-GitHub-Delivery": delivery, "X-GitHub-Event": "push"})
print(r.status_code, r.text)

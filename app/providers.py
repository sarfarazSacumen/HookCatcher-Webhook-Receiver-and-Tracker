"""Provider adapters: how each Git host proves identity and names a delivery."""
import hashlib
import hmac


class GitHub:
    secret_attr = "github_secret"

    def verify(self, raw: bytes, headers, secret: str) -> bool:
        received = headers.get("x-hub-signature-256", "")
        expected = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
        # compare bytes: compare_digest raises on non-ASCII str input
        return hmac.compare_digest(expected.encode(), received.encode())

    def delivery_id(self, headers):
        return headers.get("x-github-delivery")

    def event_type(self, headers):
        return headers.get("x-github-event", "unknown")

    def repository(self, payload: dict):
        return (payload.get("repository") or {}).get("full_name")


class GitLab:
    """GitLab-style shared token: the header carries the token itself."""
    secret_attr = "gitlab_token"

    def verify(self, raw: bytes, headers, secret: str) -> bool:
        received = headers.get("x-gitlab-token", "")
        return hmac.compare_digest(secret.encode(), received.encode())

    def delivery_id(self, headers):
        return headers.get("idempotency-key") or headers.get("x-gitlab-event-uuid")

    def event_type(self, headers):
        return headers.get("x-gitlab-event", "unknown")

    def repository(self, payload: dict):
        return (payload.get("project") or {}).get("path_with_namespace")


PROVIDERS = {"github": GitHub(), "gitlab": GitLab()}

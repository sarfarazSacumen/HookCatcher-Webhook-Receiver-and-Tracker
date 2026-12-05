import os
from dataclasses import dataclass, field


@dataclass
class Settings:
    # repr=False keeps secrets out of logs and tracebacks that print this object
    github_secret: str = field(default="", repr=False)
    gitlab_token: str = field(default="", repr=False)
    db_path: str = "hookcatcher.db"
    max_attempts: int = 5
    backoff_base: float = 1.0
    backoff_max: float = 60.0
    rate_limit_per_minute: int = 100
    max_body_bytes: int = 1_000_000

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            github_secret=os.getenv("GITHUB_WEBHOOK_SECRET", ""),
            gitlab_token=os.getenv("GITLAB_WEBHOOK_TOKEN", ""),
            db_path=os.getenv("DB_PATH", "hookcatcher.db"),
            max_attempts=int(os.getenv("MAX_ATTEMPTS", "5")),
            backoff_base=float(os.getenv("BACKOFF_BASE_SECONDS", "1")),
            backoff_max=float(os.getenv("BACKOFF_MAX_SECONDS", "60")),
            rate_limit_per_minute=int(os.getenv("RATE_LIMIT_PER_MINUTE", "100")),
        )

    def redact(self, text: str) -> str:
        for secret in (self.github_secret, self.gitlab_token):
            if secret:
                text = text.replace(secret, "***")
        return text

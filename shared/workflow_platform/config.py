from __future__ import annotations

from functools import lru_cache
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "workflow-platform"
    environment: str = "dev"
    database_url: str = "sqlite+aiosqlite:///./workflow.db"
    redis_url: str = "redis://localhost:6379/0"
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    log_level: str = "INFO"
    scheduler_interval_sec: int = 2
    worker_poll_interval_sec: int = 1
    heartbeat_interval_sec: int = 5
    stale_worker_after_sec: int = 20
    default_worker_id: str = "worker-general-1"
    default_worker_hostname: str = "worker-general-1"
    default_worker_capabilities: dict[str, Any] = Field(
        default_factory=lambda: {"os": "linux", "runtime": "python3.11", "gpu": False, "queue": "general"}
    )
    default_worker_concurrency: int = 2
    metrics_namespace: str = "workflow_platform"
    allow_insecure_dev_auth: bool = False
    admin_api_key: str = ""
    operator_api_keys: dict[str, str] = Field(default_factory=dict)
    worker_api_keys: dict[str, str] = Field(default_factory=dict)
    registered_workers: dict[str, dict[str, Any]] = Field(default_factory=dict)

    def model_post_init(self, __context: Any) -> None:
        if self.allow_insecure_dev_auth:
            if not self.admin_api_key:
                self.admin_api_key = "dev-admin-key"
            if not self.operator_api_keys:
                self.operator_api_keys = {"operator-demo": "dev-operator-key"}
            if not self.worker_api_keys:
                self.worker_api_keys = {"worker-general-1": "dev-worker-key"}
            if not self.registered_workers:
                self.registered_workers = {
                    "worker-general-1": {
                        "hostname": "worker-general-1",
                        "capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False, "queue": "general"},
                        "concurrency_limit": 2,
                    }
                }
            return

        missing = []
        if not self.admin_api_key:
            missing.append("ADMIN_API_KEY")
        if not self.operator_api_keys:
            missing.append("OPERATOR_API_KEYS")
        if not self.worker_api_keys:
            missing.append("WORKER_API_KEYS")
        if not self.registered_workers:
            missing.append("REGISTERED_WORKERS")
        if missing:
            raise ValueError(f"Missing required auth configuration: {', '.join(missing)}")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

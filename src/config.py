"""Environment-backed configuration. Cloud paths must use shared storage."""

import logging
import re
from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LAKEBRIDGE_", env_file=".env", extra="ignore", env_ignore_empty=True
    )
    root: str = "data"
    local: bool = True
    project: str = ""
    dataset: str = "lakebridge"
    location: str = "US"
    bucket: str = ""
    vertex_location: str = "us-central1"
    model: str = "gemini-2.5-flash"
    max_bytes: int = Field(100_000_000, gt=0)
    databricks_job_id: int | None = None

    @model_validator(mode="after")
    def validate_cloud(self) -> "Settings":
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", self.dataset):
            raise ValueError("Invalid dataset identifier")
        if not self.local:
            if not self.project or not self.bucket or not self.root.startswith("gs://"):
                raise ValueError("Cloud requires project, bucket and gs:// root")
            if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}", self.project):
                raise ValueError("Invalid project identifier")
        return self

    def path(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *parts])


@lru_cache
def settings() -> Settings:
    return Settings()


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

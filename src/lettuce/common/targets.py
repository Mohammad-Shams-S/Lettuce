import re
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5, UUID

import yaml
from pydantic import (
    BaseModel,
    Field,
    field_validator,
    model_validator,
    HttpUrl,
    TypeAdapter, ValidationError,
)

_HTTP_URL = TypeAdapter(HttpUrl)


class TargetConfig(BaseModel):
    id: UUID
    url: str
    name: str = ""
    interval_seconds: int = Field(ge=5, le=300)
    regex: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _defaults(cls, data: Any) -> Any:
        # Runs before field validation: derive id (deterministic uuid5 from URL)
        # and name (URL) when not supplied explicitly.
        if not isinstance(data, dict):
            return data
        d = dict(data)
        url = d.get("url")
        if isinstance(url, str):
            url = url.strip()
            d["url"] = url
            if not d.get("id"):
                d["id"] = uuid5(NAMESPACE_URL, url)
            if not d.get("name"):
                d["name"] = url
        return d

    @field_validator("url")
    @classmethod
    def _validate_url(cls, v: str) -> str:
        v = v.strip()
        try:
            _HTTP_URL.validate_python(v)
        except ValidationError as exc:
            raise ValueError(
                f"url must be a valid absolute http(s) URL, got {v!r}",
            ) from exc
        return v

    @field_validator("regex")
    @classmethod
    def _validate_regex(cls, v: str | None) -> str | None:
        if v is None:
            return None
        try:
            re.compile(v)
        except re.error as exc:
            raise ValueError(f"invalid regex {v!r}: {exc}") from exc
        return v

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        if not v:
            raise ValueError("name cannot be empty")
        return v


class TargetsFile(BaseModel):
    targets: list[TargetConfig] = Field(default_factory=list)

    @field_validator("targets")
    @classmethod
    def _unique(cls, v: list[TargetConfig]) -> list[TargetConfig]:
        urls: set[str] = set()
        names: set[str] = set()
        for t in v:
            if t.url in urls:
                raise ValueError(f"duplicate target url: {t.url}")
            if t.name in names:
                raise ValueError(f"duplicate target name: {t.name}")
            urls.add(t.url)
            names.add(t.name)
        return v


def load_targets(path: str | Path) -> list[TargetConfig]:
    """Load and validate the targets YAML file."""
    p = Path(path)
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    return TargetsFile.model_validate(raw).targets

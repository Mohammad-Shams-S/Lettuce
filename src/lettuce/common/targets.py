import re
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

import yaml
from pydantic import (
    BaseModel,
    Field,
    HttpUrl,
    TypeAdapter,
    ValidationError,
    field_validator,
    model_validator,
)

_HTTP_URL = TypeAdapter(HttpUrl)


class TargetBase(BaseModel):
    id: UUID
    name: str
    url: str
    interval_seconds: int
    regex: str | None = None
    expected_status: int | None = None


class TargetConfig(TargetBase):
    name: str = ""
    interval_seconds: int = Field(ge=5, le=300)
    expected_status: int | None = Field(None, ge=100, le=599)

    @model_validator(mode="before")
    @classmethod
    def _defaults(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        d = dict(data)
        url = d.get("url")
        if isinstance(url, str):
            url = url.strip()
            d["url"] = url
            if not d.get("name"):
                d["name"] = url
            if not d.get("id"):
                d["id"] = uuid5(NAMESPACE_URL, str(d["name"]))
        return d

    @field_validator("url")
    @classmethod
    def _validate_url(cls, v: str) -> str:
        try:
            _HTTP_URL.validate_python(v)
        except ValidationError as exc:
            raise ValueError(f"url must be a valid absolute http(s) URL, got {v!r}") from exc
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
        ids: set[UUID] = set()
        for t in v:
            if t.url in urls:
                raise ValueError(f"duplicate target url: {t.url}")
            if t.name in names:
                raise ValueError(f"duplicate target name: {t.name}")
            if t.id in ids:
                raise ValueError(f"duplicate target id: {t.id}")
            urls.add(t.url)
            names.add(t.name)
            ids.add(t.id)
        return v


def load_targets(path: str | Path) -> list[TargetConfig]:
    p = Path(path)
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    return TargetsFile.model_validate(raw).targets

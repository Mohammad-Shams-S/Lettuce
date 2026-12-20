from pathlib import Path
from uuid import UUID

import pytest
from pydantic import ValidationError

from lettuce.common.targets import TargetConfig, TargetsFile, load_targets


def test_minimal_target_defaults_name_to_url():
    # pyrefly: ignore[missing-argument]
    t = TargetConfig(url="https://example.com", interval_seconds=30)
    assert t.name == "https://example.com"
    assert t.regex is None


def test_explicit_name_is_kept():
    # pyrefly: ignore[missing-argument]
    t = TargetConfig(url="https://example.com", interval_seconds=30, name="homepage")
    assert t.name == "homepage"


def test_empty_name_defaults_to_url():
    # pyrefly: ignore[missing-argument]
    t = TargetConfig(url="https://example.com", interval_seconds=30, name="")
    assert t.name == "https://example.com"


@pytest.mark.parametrize(
    "url",
    [
        "https://go ogle.com",
        "ftp://example.com",
        "example.com",
        "/relative/path",
        "http://",
        "",
    ],
)
def test_invalid_urls_are_rejected(url):
    with pytest.raises(ValidationError):
        # pyrefly: ignore[missing-argument]
        TargetConfig(url=url, interval_seconds=30)


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost:8000",
        "http://127.0.0.1:8080/health",
        "https://does-not-exist.invalid",
        "https://example.com/path?q=1",
    ],
)
def test_valid_urls_are_accepted(url):
    # pyrefly: ignore[missing-argument]
    assert TargetConfig(url=url, interval_seconds=30).url == url


@pytest.mark.parametrize("interval,ok", [(4, False), (5, True), (300, True), (301, False)])
def test_interval_bounds(interval, ok):
    if ok:
        # pyrefly: ignore[missing-argument]
        assert (
            TargetConfig(url="https://example.com", interval_seconds=interval).interval_seconds
            == interval
        )
    else:
        with pytest.raises(ValidationError):
            # pyrefly: ignore[missing-argument]
            TargetConfig(url="https://example.com", interval_seconds=interval)


def test_invalid_regex_is_rejected():
    with pytest.raises(ValidationError):
        # pyrefly: ignore[missing-argument]
        TargetConfig(url="https://example.com", interval_seconds=30, regex="(")


def test_valid_regex_is_accepted():
    # pyrefly: ignore[missing-argument]
    t = TargetConfig(url="https://example.com", interval_seconds=30, regex="hello.*")
    assert t.regex == "hello.*"


def test_duplicate_urls_are_rejected():
    with pytest.raises(ValidationError):
        TargetsFile(
            targets=[
                {"url": "https://example.com", "interval_seconds": 30},
                {"url": "https://example.com", "interval_seconds": 60},
            ]
        )


def test_duplicate_names_are_rejected():
    with pytest.raises(ValidationError):
        TargetsFile(
            targets=[
                {"url": "https://a.example", "interval_seconds": 30, "name": "dup"},
                {"url": "https://b.example", "interval_seconds": 30, "name": "dup"},
            ]
        )


def test_load_targets(tmp_path: Path):
    p = tmp_path / "targets.yaml"
    p.write_text(
        "targets:\n"
        "  - name: example\n"
        "    url: https://example.com\n"
        "    interval_seconds: 30\n"
        "  - url: https://httpbin.org/status/200\n"
        "    interval_seconds: 15\n"
        "    regex: httpbin\n",
        encoding="utf-8",
    )
    targets = load_targets(p)
    assert [t.name for t in targets] == ["example", "https://httpbin.org/status/200"]
    assert targets[1].regex == "httpbin"


def test_load_targets_empty_file(tmp_path: Path):
    p = tmp_path / "targets.yaml"
    p.write_text("", encoding="utf-8")
    assert load_targets(p) == []


def test_id_defaults_to_deterministic_uuid5():
    # pyrefly: ignore[missing-argument]
    a = TargetConfig(url="https://example.com", interval_seconds=30)
    # pyrefly: ignore[missing-argument]
    b = TargetConfig(url="https://example.com", interval_seconds=60)
    assert a.id == b.id
    # pyrefly: ignore[missing-argument]
    assert a.id != TargetConfig(url="https://other.example", interval_seconds=30).id


def test_explicit_id_is_kept():
    explicit = UUID("4f8e6b1e-2c1a-4b8f-9a3d-7e6f5c4b3a21")
    t = TargetConfig(url="https://example.com", interval_seconds=30, id=explicit)
    assert t.id == explicit


def test_expected_status_optional_and_bounded():
    t = TargetConfig(url="https://example.com", interval_seconds=30)
    assert t.expected_status is None
    assert (
        TargetConfig(
            url="https://example.com", interval_seconds=30, expected_status=201
        ).expected_status
        == 201
    )
    for bad in (99, 600):
        with pytest.raises(ValidationError):
            TargetConfig(url="https://example.com", interval_seconds=30, expected_status=bad)


def test_id_derives_from_name():
    a = TargetConfig(url="https://a.example", interval_seconds=30, name="alpha")
    b = TargetConfig(url="https://b.example", interval_seconds=30, name="alpha")
    assert a.id == b.id

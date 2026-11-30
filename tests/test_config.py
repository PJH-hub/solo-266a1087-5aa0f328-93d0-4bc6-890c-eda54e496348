"""Configuration parsing and startup validation."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.config import ConfigError, Settings
from app.main import create_app
from tests.conftest import build_sample


def test_defaults(monkeypatch):
    for name in [
        "GSB_MANIFEST_PATH",
        "GSB_NEAR_ROOT",
        "GSB_ORIGIN_BASE_URL",
        "GSB_ORIGIN_BUDGET_BYTES",
        "GSB_ORIGIN_TIMEOUT_SECONDS",
    ]:
        monkeypatch.delenv(name, raising=False)
    settings = Settings.from_env()
    assert settings.origin_budget_bytes == 4 * 1024 * 1024
    assert settings.origin_base_url == "http://127.0.0.1:9000"


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("GSB_MANIFEST_PATH", "/tmp/m.json")
    monkeypatch.setenv("GSB_NEAR_ROOT", "/tmp/near")
    monkeypatch.setenv("GSB_ORIGIN_BASE_URL", "http://origin:9000/")
    monkeypatch.setenv("GSB_ORIGIN_BUDGET_BYTES", "12345")
    monkeypatch.setenv("GSB_ORIGIN_TIMEOUT_SECONDS", "2.5")
    settings = Settings.from_env()
    assert str(settings.manifest_path) == "/tmp/m.json"
    assert str(settings.near_root) == "/tmp/near"
    assert settings.origin_base_url == "http://origin:9000"
    assert settings.origin_budget_bytes == 12345
    assert settings.origin_timeout_seconds == 2.5


@pytest.mark.parametrize(
    "name,value",
    [
        ("GSB_ORIGIN_BUDGET_BYTES", "not-a-number"),
        ("GSB_ORIGIN_BUDGET_BYTES", "-1"),
        ("GSB_ORIGIN_TIMEOUT_SECONDS", "0"),
        ("GSB_ORIGIN_TIMEOUT_SECONDS", "later"),
        ("GSB_ORIGIN_BASE_URL", "file:///etc/passwd"),
        ("GSB_ORIGIN_BASE_URL", "origin:9000"),
    ],
)
def test_invalid_env_rejected(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigError):
        Settings.from_env()


def test_app_refuses_to_start_without_a_manifest(tmp_path):
    from app.config import Settings
    from common.manifest import ManifestError

    settings = Settings(manifest_path=tmp_path / "missing.json", near_root=tmp_path)
    app = create_app(settings=settings)
    with pytest.raises(ManifestError):
        with TestClient(app):
            pass


def test_app_refuses_to_start_with_invalid_manifest(tmp_path):
    from app.config import Settings
    from common.manifest import ManifestError

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps({"restore_points": []}))
    settings = Settings(manifest_path=manifest_path, near_root=tmp_path)
    app = create_app(settings=settings)
    with pytest.raises(ManifestError):
        with TestClient(app):
            pass


def test_app_starts_with_valid_manifest(tmp_path):
    sample = build_sample(
        tmp_path / "data", {"rp": {"blocks": 1, "missing_local": set()}}
    )
    app = create_app(
        settings=Settings(
            manifest_path=sample.manifest_path,
            near_root=sample.local_root,
            origin_base_url="http://127.0.0.1:1",
            origin_budget_bytes=10,
        )
    )
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        response = client.get("/restore-points/rp/blocks/0")
        assert response.status_code == 200
        assert response.headers["x-block-source"] == "near"

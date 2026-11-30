"""Container and development entry points, plus static runtime checks."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def test_compose_file_parses_and_declares_services():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    services = compose["services"]
    assert {"origin", "restore-api"} <= set(services)
    assert services["restore-api"]["depends_on"]
    origin = services["origin"]["environment"]
    api = services["restore-api"]["environment"]
    assert "GSB_ORIGIN_ROOT" in origin
    assert "GSB_ORIGIN_BASE_URL" in api
    assert "GSB_ORIGIN_BUDGET_BYTES" in api


def test_sample_manifest_is_valid_and_matches_files():
    from common.manifest import load_manifest

    manifest = load_manifest(ROOT / "data" / "manifest.json")
    assert manifest.restore_points
    for point in manifest.restore_points.values():
        for spec in point.blocks.values():
            origin_file = ROOT / "data" / "origin" / point.id / spec.filename
            assert origin_file.is_file(), origin_file
            assert origin_file.stat().st_size == spec.length


def test_sample_data_generator_is_idempotent(tmp_path):
    script = ROOT / "scripts" / "make_sample_data.py"
    subprocess.run(
        [sys.executable, "-I", str(script), "--root", str(tmp_path)],
        check=True,
        capture_output=True,
    )
    first = (tmp_path / "manifest.json").read_text()
    subprocess.run(
        [sys.executable, "-I", str(script), "--root", str(tmp_path)],
        check=True,
        capture_output=True,
    )
    assert (tmp_path / "manifest.json").read_text() == first
    from common.manifest import load_manifest

    assert load_manifest(tmp_path / "manifest.json").restore_points


def test_script_rejects_unknown_root_argument(tmp_path):
    result = subprocess.run(
        [sys.executable, "-I", str(ROOT / "scripts" / "make_sample_data.py"), "--bogus"],
        capture_output=True,
    )
    assert result.returncode != 0


def test_requirements_pins_runtime_dependencies():
    requirements = (ROOT / "requirements.txt").read_text()
    for package in ("fastapi", "uvicorn", "httpx"):
        assert package in requirements


def test_dockerfile_is_present_and_runs_uvicorn():
    dockerfile = (ROOT / "Dockerfile").read_text()
    assert "uvicorn" in dockerfile
    assert "app.main:app" in dockerfile


def test_origin_is_started_as_a_factory(tmp_path):
    """The origin reads its manifest at startup, so it must use --factory."""
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    command = compose["services"]["origin"]["command"]
    assert "offsite.main:create_app" in command
    assert "--factory" in command


def test_compose_budget_and_origin_urls_are_wired():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    services = compose["services"]
    origin_url = services["restore-api"]["environment"]["GSB_ORIGIN_BASE_URL"]
    assert origin_url == "http://origin:9000"
    # Exactly one worker: the quota ledger is per process.
    assert services["restore-api"]["command"][-1] == "1"
    assert services["origin"]["command"][-1] == "1"


def test_compose_does_not_publish_the_origin_port():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    assert "ports" not in compose["services"]["origin"]
    assert compose["services"]["restore-api"]["ports"] == ["8000:8000"]

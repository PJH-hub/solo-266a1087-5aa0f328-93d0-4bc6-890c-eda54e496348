"""Unit tests for the manifest parser."""

from __future__ import annotations

import json

import pytest

from common.manifest import ManifestError, load_manifest, parse_manifest


def base_block(**overrides):
    block = {
        "index": 0,
        "length": 4,
        "sha256": "a" * 64,
        "file": "000000.blk",
    }
    block.update(overrides)
    return block


def test_parse_basic_manifest(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "restore_points": [
                    {
                        "id": "rp-1",
                        "description": "test",
                        "blocks": [base_block()],
                    }
                ],
            }
        )
    )
    manifest = load_manifest(path)
    assert manifest.version == 1
    assert set(manifest.restore_points) == {"rp-1"}
    spec = manifest.require_block("rp-1", 0)
    assert spec.length == 4
    assert spec.filename == "000000.blk"


def test_restore_points_may_be_a_mapping(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "restore_points": {
                    "rp-1": {"blocks": [base_block(index=3)]},
                }
            }
        )
    )
    manifest = load_manifest(path)
    assert manifest.require_block("rp-1", 3).index == 3


def test_digest_may_have_sha256_prefix(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "restore_points": [
                    {
                        "id": "rp",
                        "blocks": [base_block(sha256="sha256:" + "b" * 64)],
                    }
                ]
            }
        )
    )
    assert load_manifest(path).require_block("rp", 0).sha256 == "b" * 64


@pytest.mark.parametrize(
    "filename",
    ["../escape.blk", "sub/dir.blk", ".hidden", "", "/etc/passwd", "a\\b"],
)
def test_block_filenames_must_be_plain(tmp_path, filename):
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "restore_points": [
                    {"id": "rp", "blocks": [base_block(file=filename)]}
                ]
            }
        )
    )
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_duplicate_block_index_rejected(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "restore_points": [
                    {
                        "id": "rp",
                        "blocks": [base_block(), base_block(index=1), base_block(index=1)],
                    }
                ]
            }
        )
    )
    with pytest.raises(ManifestError):
        load_manifest(path)


def test_empty_restore_point_rejected():
    with pytest.raises(ManifestError):
        parse_manifest({"restore_points": [{"id": "rp", "blocks": []}]})


def test_unknown_restore_point_and_block():
    manifest = parse_manifest(
        {"restore_points": [{"id": "rp", "blocks": [base_block()]}]}
    )
    with pytest.raises(KeyError):
        manifest.require_restore_point("nope")
    with pytest.raises(KeyError):
        manifest.require_block("rp", 9)


def test_manifest_to_dict_round_trip():
    manifest = parse_manifest(
        {"restore_points": [{"id": "rp", "blocks": [base_block()]}]}
    )
    assert manifest.to_dict()["restore_points"][0]["blocks"][0]["index"] == 0

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import pytest

from conda_index.api import update_index as api_update_index
from conda_index.cli import cli
from conda_index.index import ChannelIndex, update_index
from conda_index.index.cache import BaseCondaIndexCache

PACKAGES = {
    "noarch": "conda-index-pkg-a-1.0-pyhed9eced_1.tar.bz2",
    "osx-64": "conda-index-pkg-a-1.0-py27h5e241af_0.tar.bz2",
}


@pytest.fixture
def package_channel(tmp_path):
    channel = tmp_path / "channel"
    for subdir, filename in PACKAGES.items():
        (channel / subdir).mkdir(parents=True)
        shutil.copyfile(
            Path(__file__).parent / "archives" / filename,
            channel / subdir / filename,
        )
    (channel / "noarch" / "patch_instructions.json").write_text(
        json.dumps(
            {
                "patch_instructions_version": 1,
                "packages": {PACKAGES["noarch"]: {"depends": ["patched-dep"]}},
            }
        )
    )
    return channel


def run_index(entrypoint, channel, cache_dir, output_dir):
    if entrypoint == "cli":
        args = [str(channel), "--cache-dir", str(cache_dir), "--threads", "1"]
        if output_dir is not None:
            args.extend(["--output", str(output_dir)])
        cli(args)
    elif entrypoint == "channel":
        ChannelIndex(
            channel,
            channel_name=None,
            cache_root=cache_dir,
            output_root=output_dir,
            threads=1,
        ).index(patch_generator=None)
    else:
        index = api_update_index if entrypoint == "api" else update_index
        index(channel, cache_dir=cache_dir, output_dir=output_dir, threads=1)


@pytest.mark.parametrize("entrypoint", ["cli", "channel", "index", "api"])
@pytest.mark.parametrize("separate_output", [False, True])
def test_separate_cache_reuses_metadata(
    entrypoint, separate_output, package_channel, tmp_path, monkeypatch
):
    """Redirecting the cache must preserve package discovery, patches, and reuse."""
    cache_dir = tmp_path / "cache"
    output_dir = tmp_path / "output" if separate_output else None
    output = output_dir or package_channel
    original_files = sorted(
        p.relative_to(package_channel) for p in package_channel.rglob("*")
    )
    source_dirs = [package_channel, *(package_channel / subdir for subdir in PACKAGES)]
    if separate_output and os.name != "nt":
        for directory in source_dirs:
            directory.chmod(0o555)

    try:
        run_index(entrypoint, package_channel, cache_dir, output_dir)
        first_repodata = {}
        for subdir, filename in PACKAGES.items():
            assert (cache_dir / subdir / ".cache" / "cache.db").is_file()
            assert not (package_channel / subdir / ".cache").exists()
            assert not (output / subdir / ".cache").exists()
            repodata = json.loads((output / subdir / "repodata.json").read_text())
            assert set(repodata["packages"]) == {filename}
            first_repodata[subdir] = repodata
        assert first_repodata["noarch"]["packages"][PACKAGES["noarch"]]["depends"] == [
            "patched-dep"
        ]

        def unexpected_package_read(self, filename):
            pytest.fail(f"Unchanged package was reopened: {filename}")

        monkeypatch.setattr(BaseCondaIndexCache, "open", unexpected_package_read)
        run_index(entrypoint, package_channel, cache_dir, output_dir)
        for subdir in PACKAGES:
            assert (
                json.loads((output / subdir / "repodata.json").read_text())
                == first_repodata[subdir]
            )
        if separate_output:
            assert (
                sorted(
                    p.relative_to(package_channel) for p in package_channel.rglob("*")
                )
                == original_files
            )
    finally:
        if separate_output and os.name != "nt":
            for directory in source_dirs:
                directory.chmod(0o755)


def test_cache_root_with_process_pool(package_channel, tmp_path):
    cache_dir = tmp_path / "cache"
    output_dir = tmp_path / "output"
    ChannelIndex(
        package_channel,
        channel_name=None,
        cache_root=cache_dir,
        output_root=output_dir,
        threads=2,
    ).index(patch_generator=None)
    for subdir, filename in PACKAGES.items():
        assert (cache_dir / subdir / ".cache" / "cache.db").is_file()
        repodata = json.loads((output_dir / subdir / "repodata.json").read_text())
        assert set(repodata["packages"]) == {filename}


def test_api_rejects_shared_cache_for_multiple_channels(tmp_path):
    with pytest.raises(ValueError, match="cache_dir.*multiple"):
        api_update_index(
            [tmp_path / "first", tmp_path / "second"], cache_dir=tmp_path / "cache"
        )
    assert not (tmp_path / "cache").exists()


def test_postgresql_identifier_uses_cache_root(tmp_path):
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("psycopg2")
    from conda_index.postgres.cache import PsqlCache

    channel = tmp_path / "channel"
    cache_dir = tmp_path / "cache"
    first = PsqlCache(channel, "noarch", cache_root=cache_dir)
    second = PsqlCache(channel, "osx-64", cache_root=cache_dir)
    assert (cache_dir / ".cache" / "cache.json").is_file()
    assert first.channel_id == second.channel_id
    assert not second.cache_is_brand_new
    assert not channel.exists()

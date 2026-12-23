"""
Show how an API user might use ChannelIndex() to generate .whl repodata.
"""

import json
from pathlib import Path

from conda_index.index import ChannelIndex
from conda_index.index.matchspec import v3_record
from conda_index.utils import CONDA_PACKAGE_EXTENSIONS

HERE = Path(__file__).parent


def test_demonstrate_wheel(tmp_path: Path):
    """
    Write v3 draft format .whl repodata to tmp_path.
    """
    channel_index = ChannelIndex(
        tmp_path,
        "haswheels",  # channel name if different than last segment of tmp_path
        repodata_v3=True,
        write_current_repodata=False,
        cache_kwargs={
            "package_extensions": CONDA_PACKAGE_EXTENSIONS + (".whl",),
            "include_stages": ["md"],
        },
    )
    cache = channel_index.cache_for_subdir("noarch")

    input = json.loads((HERE / "demonstrate_wheel.json").read_text())
    wheels = {
        f"{path}.whl": repodata for (path, repodata) in input["v3"]["whl"].items()
    }

    # Define the set all packages that will be included in repodata.json, or add
    # packages and leave existing packages if ChannelIndex.update_only == True.
    # This updates the list of packages in the "upstream" state in the Stat()
    # table. Cached package metadata (stat table where state = 'indexed',
    # index_json table, etc.) is retained even if those package names are no
    # longer included in the repodata.json output.

    def listdir_like():
        for path, repodata in wheels.items():
            assert "sha256" in repodata
            if "md5" not in repodata:
                repodata["md5"] = None
            yield {
                "path": cache.database_path(path),
                "size": repodata["size"],
                "mtime": repodata.get(
                    "timestamp", 1
                ),  # timestamp missing from generate.py wheel repodata
                "repodata": repodata,
            }

    cache.store_md_state(listdir_like())
    assert all(
        "indexed_timestamp" not in record for record in input["v3"]["whl"].values()
    )

    # packages from database
    packages = cache.indexed_packages()
    assert len(packages.packages_whl) == len(wheels)
    assert all(
        isinstance(record["indexed_timestamp"], int)
        for record in packages.packages_whl.values()
    )

    # repodata.json without repodata patches applied. Saved to
    # repodata_from_packages in full index() method, but in this case there are
    # no patches.
    repodata_json = channel_index.index_subdir("noarch")
    assert "v3" in repodata_json

    # Write complete repodata to output path for all detected subdirs. Normal
    # conda-index API users would only call this method. Since we passed
    # update_only=True, save_fs_state=False to ChannelIndex, this skips
    # extracting packages from channel_root and only outputs metadata from the
    # database.
    channel_index.index(None)

    assert list(p.name for p in tmp_path.iterdir()) == ["noarch"]
    assert (tmp_path / "noarch" / "repodata.json").exists()

    output = json.loads((tmp_path / "noarch" / "repodata.json").read_text())
    for record in output["v3"]["whl"].values():
        assert isinstance(record.pop("indexed_timestamp"), int)
    assert output["v3"]["whl"] == {
        key: v3_record(record) for key, record in input["v3"]["whl"].items()
    }

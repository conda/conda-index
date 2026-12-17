from conda_index.index import ChannelIndex
from conda_index.index.cache import IndexedPackages, IndexedShard
from conda_index.index.matchspec import cep48_matchspec, v3_record


def test_cep48_matchspec():
    cases = {
        "python": "python",
        "pip[]": "pip",
        "python >=3.8": 'python[version=">=3.8"]',
        "numpy 1.16.* py37_0": 'numpy[version="1.16.*",build="py37_0"]',
        'name[version=">=1,<2"]': 'name[version=">=1,<2"]',
        "package[version=2,build_number=0,when=__unix]": (
            'package[version="2",build_number="0",when="__unix"]'
        ),
        "pkg[extras=[docs],flags=[cuda]]": "pkg[extras=[docs],flags=[cuda]]",
        "fastapi-cli[standard]>=0.0.5": (
            'fastapi-cli[version=">=0.0.5",extras=[standard]]'
        ),
    }
    for original, expected in cases.items():
        assert cep48_matchspec(original) == expected


def test_v3_record():
    record = {
        "depends": ["python >=3.8", "numpy"],
        "constrains": ["openssl >=1.1"],
        "extra_depends": {"test": ["pytest >=7"]},
    }
    v3 = v3_record(record)
    assert v3["depends"] == ['python[version=">=3.8"]', "numpy"]
    assert v3["constrains"] == ['openssl[version=">=1.1"]']
    assert v3["extra_depends"] == {"test": ['pytest[version=">=7"]']}
    assert record["depends"] == ["python >=3.8", "numpy"]


def test_v3_only(tmp_path):
    record = {"depends": ["python >=3.8"]}
    packages = IndexedPackages(
        packages={"pkg-1.0-0.tar.bz2": record},
        packages_conda={},
        packages_whl={},
    )
    shard = IndexedShard(
        name="pkg",
        packages={"pkg-1.0-0.tar.bz2": record},
        packages_conda={},
        packages_whl={},
    )

    v3 = ChannelIndex(tmp_path, "noarch", repodata_v3=True)
    emitted = v3._extract_indexed_packages_v3(packages)["tar.bz2"]["pkg-1.0-0"]
    assert emitted["depends"] == ['python[version=">=3.8"]']
    assert record["depends"] == ["python >=3.8"]
    assert (
        v3._indexed_shard_to_repodata(shard)["v3"]["tar.bz2"]["pkg-1.0-0"]["depends"]
        == (emitted["depends"])
    )

    classic = ChannelIndex(
        tmp_path, "noarch", repodata_v3=False
    )._indexed_shard_to_repodata(shard)
    assert "v3" not in classic
    assert classic["packages"]["pkg-1.0-0.tar.bz2"]["depends"] == ["python >=3.8"]

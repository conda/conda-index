# V3 Repodata

## Overview

[Repodata v3](https://github.com/conda/ceps/pull/146) is a proposal that
includes a top-level `v3` key and sub-levels named after package extensions
(`.tar.bz2`, `.conda`, `.whl`). `conda-index` can generate `v3` repodata by
using the `--repodata-next` flag:

```bash
conda index /path/to/channel --repodata-next
```

Or via the Python API:

```python
from conda_index.index import ChannelIndex

channel_index = ChannelIndex("/path/to/channel", "my_channel", repodata_v3=True)
channel_index.index(...)
```

## Structure

With v3 repodata enabled, the generated `repodata.json` has the following
structure:

```json
{
  "info": {
    "repodata_revisions": {
      "v3": {
        "n_packages": 1,
        "newest": 1758039171969,
        "oldest": 1758039171969
      }
    },
    "subdir": "noarch"
  },
  "packages": {},
  "packages.conda": {},
  "removed": [],
  "repodata_version": 1,
  "v3": {
    "conda": {
      "zstd-1.5.7-h817c040_0": {
        "build": "h817c040_0",
        "build_number": 0,
        "depends": []
      }
    },
    "tar.bz2": {},
    "whl": {}
  }
}
```

## MatchSpec strings

v3 `depends`, `constrains`, and `extra_depends` use [CEP 48](https://conda.org/learn/ceps/cep-0048/)
MatchSpecs: a bare name stays bare (`python`); anything else is
`python[version=">=3.8"]`. Classic `packages` and `packages.conda` are unchanged.

## Indexed timestamps

Following [CEP 47](https://conda.org/learn/ceps/cep-0047/), every package
record includes an `indexed_timestamp`. It is the Unix time in milliseconds
when `conda-index` first added the artifact to its cache. The value is emitted
in classic repodata, sharded repodata, and v3 repodata.

`conda-index` assigns the current indexing time to new artifacts and ignores
any `indexed_timestamp` embedded by a package builder. It persists the value in
the index cache and preserves it across later indexing runs, including when an
artifact's modification time changes.

Cached records created before this field existed are backfilled once (every time
conda-index runs, it checks for paths that are missing `indexed_timestamp`). The
package `timestamp` is preferred, the file modification time is used if the
package has no `timestamp`. The current time is used in the unlikely case that
`timestamp` is in the future.

For v3 repodata, `info.repodata_revisions.v3.oldest` and `newest` are the
minimum and maximum `indexed_timestamp` values in that revision.

## Run-Exports in Shards (CEP 21)

When using sharded repodata (`--write-shards`), each shard includes
`run_exports` data for its packages. This implements [CEP
21](https://github.com/conda/ceps/blob/main/cep-0021.md).

Run-exports describe which dependencies a package imposes on packages that link
against it. Including this information directly in the repodata shards helps
build tools to generate correct dependencies for new packages.

In sharded repodata, a `run_exports` field is included inside individual package
records, instead of collecting all `run_exports` in their own section or in a
separate file.

Run-exports is always included in sharded repodata

### Shard Structure with Run-Exports

Each per-package shard (stored as `<hash>.msgpack.zst`) looks something like this:

```json
{
  "packages.conda": {
    "arrow-c-glib-23.0.1-heb0d9f2_0.conda": {
      "name": "arrow-c-glib",
      "build": "heb0d9f2_0",
      "build_number": 0,
      "version": "23.0.1",
      "depends": [],
      "run_exports": {
        "weak": [
          "arrow-c-glib >=23.0.1,<23.0.2.0a0"
        ]
      }
    }
  }
}
```

### Run-Exports JSON

A standalone `run_exports.json` file is also written per subdir when
the `--run-exports` flag is passed.

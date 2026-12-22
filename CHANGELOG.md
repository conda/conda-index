[//]: # (current developments)

## 26.12.0 (2026-12-22)

### Enhancements

* Add a persistent, server-controlled `indexed_timestamp` to package records. (#341)

### Docs

* Document indexed timestamps and v3 revision bounds. (#341)
* Use `conda-sphinx-theme` and task-oriented navigation for the documentation
  site, and fail documentation builds on warnings. (#355)

### Other

* Replace the deprecated `conda.exports.Resolve` with a small local package index in `current_repodata.py`. (#380)
* Set up Miniconda explicitly in the documentation build instead of using the copy preinstalled on the runner, which the Ubuntu 26.04 images no longer include. (#382)
* Skip PostgreSQL tests in the weekly canary run, which has no PostgreSQL installation, and open or update an issue when that run fails. (#382)
* Drop Python 3.10 support. (#388)
* Scan GitHub Actions workflows with zizmor in pre-commit. (#398, #403)
* Align the release process with conda infrastructure, including the on-demand release workflow. (#407)

### Contributors

* @conda-bot
* @danyeaw
* @dependabot[bot]
* @ForgottenProgramme made their first contribution in <https://github.com/conda/conda-index/pull/272>
* @jezdez
* @kenodegard
* @pre-commit-ci[bot]


## 0.13.0 (2026-09-01)

### Enhancements

* Switch to stdlib `compression.zstd` or `backports.zstd` instead of `zstandard` dependency (#234)
* Remove "experimental" disclaimers from CLI help text for `--write-shards` and `--db`, `--db-url` options. (#295)
* Add Python 3.14 to the GitHub Actions and Nox test matrices. (#351)

### Bug fixes

* Separate `run_exports.json` members properly for postgresql backend (#328)
* Accept CEP 26 channel path components as PostgreSQL `channel_id` values. (#329)
* Change `info.repodata_revisions` from a list to a map keyed by revision id to
  be compatible with py-rattler 0.25.0+. (#338)

### Docs

* Document v3 repodata format and CEP 21 "run_exports in shards". (#276)

### Other

* Require `msgpack >=1.1.1` (#234)
* Remove `filelock` dependency from `pyproject.toml` and remove related imports and usage in codebase. (#285)

### Contributors

* @dholth
* @jezdez
* @kenodegard
* @conda-bot
* @dependabot[bot] made their first contribution in https://github.com/conda/conda-index/pull/320
* @pre-commit-ci[bot] made their first contribution in https://github.com/conda/conda-index/pull/332



## 0.12.1 (2026-06-22)

### Bug fixes

* Fix issue running `conda index` (instead of `python -m conda_index`)
  introduced by switch from `click` to `argparse` (#306)

### Docs

* Switch to using the new on demand release process. (#302)

### Other

* Enable infrastructure-managed Dependabot configuration via conda/infrastructure templates. (#307)

### Contributors

* @danyeaw
* @dholth
* @jezdez
* @conda-bot



## 0.12.0 (2026-06-08)

### Enhancements

* Add a metadata only stage to repodata generation for adding packages to repodata without requiring the package artifacts. (#284)

### Bug fixes

* Explicitly close `sqlite3.Connection` objects opened by `CondaIndexCache`
  inside `ChannelIndex` instead of relying on the garbage collector. This
  avoids `ResourceWarning: unclosed database` on Python 3.13+ and releases
  cache database files promptly so API consumers (e.g. `conda-build`) can
  open them immediately after `update_index()` returns. (#236)
* Fix missing f-string prefix in error message. (#291)

### Deprecations

* Drop `click` dependency, use argparse. (#288)

### Contributors

* @dholth
* @jezdez
* @soapy1
* @conda-bot
* @jaimergp



## 0.11.0 (2026-04-16)

### Enhancements

* Support CEP 21 "run_exports in shards" (#232)
* Remove locking. `conda-index` will no longer try to prevent concurrent
  `conda-index` processes from indexing the same channel. (#256)
* Support experimental "repodata v3" (package data in `["v3"][<package format>]`
  dict under the top level) to support conda-pypi wheel repodata generation. A new
  `--repodata-next` command line flag places package data under `v3` key. (#262)

### Bug fixes

* Test `md5=None` in `index_json` when calling `cache.store()` (e.g. PyPI
  metadata); add type hints to assist callers. (#269)

### Deprecations

* `BaseCondaIndexCache.indexed_packages()` returns dataclass instead of tuple. (#262)
* Remove experimental `python -m conda_index.json2jlap` script to run after
  indexing; sharded repodata is the new strategy for incremental repodata
  transfer. (#273)
* `cache.indexed_shards()` yields instances of a dataclass instead of (name, {})
  tuple. (#280)

### Other

* Require `conda-package-streaming >=0.12.0` (#260)
* Many type hints added, updated. (#262)
* `BaseCondaIndexCache`'s list of valid package extensions can be overridden.
  (#262)
* Separate sharded, monolithic queries for PostgreSQL (#277)
* Remove redundant extension check when fetching shards (#281)

### Contributors

* @danyeaw
* @dholth
* @ryanskeith



## 0.10.0 (2026-02-05)

### Enhancements

* Add a flag `--update-only` that adds new or changed packages to the index, but
  keeps already-indexed packages in `repodata` even if they are missing from the
  filesystem. (#239)

### Bug fixes

* Improve `run_exports` support for PostgreSQL cache. (#239)
* Use correct `"version": 1` field in `repodata_shards` instead of
  `"repodata_version": 2`. Remove json-only `"repodata_version"` key from shards
  index. (#231)
* Add `.info.created_at` field to shards index. (#237)
* Fix bug where postgresql cache would not filter packages by channel when
  writing repodata. (#240)
* Fix PostgreSQL cache `load_all_from_cache()` to use both conditions in the query. (#253)

### Deprecations

* Default to `--no-current-repodata` in the CLI. This file is slow to generate
  for large channels and can only be used by conda's "classic" solver. Pass
  `--current-repodata` if you still need `current_repodata.json`. API users are
  not affected by this change. (#246)

### Other

* Require Python >= 3.10 (#250)

### Contributors

* @dholth
* @jezdez
* @kodegard
* @pavelzw



## 0.7.0 (2025-10-13)

### Enhancements

* Add postgresql as a supported database backend in addition to sqlite. (#199)
* Show error when `--no-write-monolithic` is combined with `--current-repodata`, `--run-exports`, or `--channeldata`. (#224)
* Add html title popup with dependencies for each build to `index.html`. (#205)
* "--html-dependencies/--no-html-dependencies" flag toggles popups. (#218)

### Docs

* Include narrative documentation for `python -m conda_index --db postgresql ...` in Sphinx (https://conda.github.io/conda-index/). (#219)

### Other

* Update `conda index` command plugin to avoid re-exported type. (#227)

### Contributors

* @dholth
* @jtroe
* @ryanskeith



## 0.6.1 (2025-05-22)

### Enhancements

* Added support for Python 3.13 in the CI test matrix and updated related
  configurations. (#203)

### Bug fixes

* In sharded repodata, set `base_url` and `shards_base_url` to `""` instead of
  leaving them undefined, for pixi compatibility. (#209)

### Other

* Add database-independent base class for (sqlite specific) CondaIndexCache.
  Return parsed data instead of str in `run_exports()`. (#206)
* Update sqlite3 create_function() arguments for "positional-only in Python
  3.15" warning. (#211)


## 0.6.0 (2025-03-27)

### Enhancements

* Add `--channeldata/--no-channeldata` flag to toggle generating channeldata.
* Add sharded repodata (repodata split into separate files per package name).

### Other

* Remove [WAL mode](https://www.sqlite.org/wal.html) from database create
  script, in case `conda-index` is used on a network file system. Note WAL mode
  is persistent, `PRAGMA journal_mode=DELETE` can be used to convert a WAL
  database back to a rollback journal mode. (#177)
* Separate current_repodata generation into own file, raising
  possibility of "doesn't depend on conda" mode.
* Update tests to account for conda-build removals. (#180)
* Publish new `conda-index` releases on PyPI automatically. (#195)

See also https://github.com/conda/conda-index/releases/tag/0.6.0

## 0.5.0 (2024-06-07)

### Enhancements

* Add experimental `python -m conda_index.json2jlap` script to run after
  indexing, to create `repodata.jlap` patch sets for incremental repodata
  downloads. (#125)
* Add `--current-repodata/--no-current-repodata` flags to control whether
  `current_repodata.json` is generated. (#139)
* Add support for CEP-15 ``base_url`` to host packages separate from repodata.
  (#150)
* Support fsspec (in the API only) to index any fsspec-supported remote
  filesystem. Also enables the input packages folder to be separate from the
  cache and output folders. (#143)

### Bug fixes

* Move `run_exports.json` query into cache, instead of directly using SQL in
  `ChannelIndex`. (#163)
* Create parents when creating `<subdir>/.cache` (#166)

### Other

* Approach 100% code coverage in test suite; reformat with ruff. (#145)
* Update CI configuration to test on more platforms (#142)
* Drop support for Python 3.7; support Python 3.8+ only. (#130)

### Contributors

* @dholth
* @jezdez
* @conda-bot



## 0.4.0 (2024-01-29)

### Enhancements

* Add --compact-json/--no-compact-json option, default to compact. (#120)
* Add an `index` subcommand using conda's new subcommand plugin hook, allowing
  `conda index` instead of `python -m conda_index`. Note the [CLI has
  changed](https://conda.github.io/conda-index/cli.html) compared to old
  `conda-index`. When `conda-build < 24.1.0` is installed, the older
  `conda-index` code will still be used instead of this plugin. (#81 via #131)

### Bug fixes

* Check size in addition to mtime when deciding which packages to
  index. (#108)
* Update cached index.json, not just stat values, for
  changed packages that are already indexed. (#108)

### Other

* Improve test coverage (#123)
* Apply `ruff --fix`; reformat code; syntax cleanup (#128)

## 0.3.0 (2023-09-21)

### Enhancements

* Add `--run-exports` to generate CEP-12 compliant `run_exports.json` documents
  for each subdir. (#102 via #110)
* Don't pretty-print `repodata.json` by default, saving time and space. (#111)

### Docs

* Improve documentation.

### Deprecations

* Require conda >= 4.14 (or any of the >= 22.x.y calver releases)

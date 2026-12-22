# conda-index

`conda-index` creates conda channels from a collection of conda packages.

The `conda_index` command operates on a channel directory. A channel directory
can't be named after a supported platform and must contain a `noarch`
subdirectory. It will usually contain other subdirectories named for conda's
supported platforms `linux-64`, `win-64`, `osx-64`, etc. Place packages into
their corresponding subdirectories. Then run conda-index to extract metadata
from these packages to generate `index.html`, `repodata.json` etc. with
summaries of the packages' metadata. `conda` uses the metadata to solve
dependencies before doing an install.

By default the metadata is output to the same directory tree as the channel
directory but it can be output to a separate tree with the `--output <output>`
parameter. The metadata cache is placed with the packages, in `.cache` folders
under each platform subdirectory by default. Use `--cache-dir <cache-root>` to
store the cache separately.

After `conda-index` has finished, its output can be used as a channel `conda
install -c file:///path/to/output ...` or would typically be placed on a web
server.

## Run normally

```sh
python -m conda_index <path to channel directory>
```
An equivalent `conda` subcommand, `conda index`, is also available.

## Store the cache separately

`--cache-dir <cache-root>` stores each platform's SQLite database at
`<cache-root>/<subdir>/.cache/cache.db`. Use a separate cache root for each channel
and reuse it on subsequent runs to avoid extracting unchanged packages again.
Existing caches are not moved automatically. An empty cache root is populated
from the package files on the first run.

For packages on an S3 FUSE mount, keep the cache and generated metadata on a local
filesystem:

```sh
python -m conda_index /mnt/s3/my-channel \
  --cache-dir /var/cache/conda-index/my-channel \
  --output /var/tmp/conda-index/my-channel
```

The source channel must contain the platform directories to index, including
`noarch`. With those directories in place, the source can be read-only. After
indexing finishes, upload the generated metadata from the output directory to
the corresponding channel directories in S3.

`--output` controls where generated metadata is written independently of
`--cache-dir`. Without `--output`, metadata is written alongside the packages.
Python callers can pass `cache_root` to `ChannelIndex`, or `cache_dir` to
`conda_index.index.update_index` and `conda_index.api.update_index`. The latter
accepts only one channel when `cache_dir` is set.

## Run for debugging

```sh
python -m conda_index --verbose --threads=1 <path to channel directory>
```

## Contributing

```sh
conda create -n conda-index "python >=3.11" conda conda-build "pip >=22"

git clone https://github.com/conda/conda-index.git
pip install -e conda-index[test]

cd conda-index
pytest
```

Pull requests that change behavior need a news entry. See [CONTRIBUTING.md](./CONTRIBUTING.md) for the steps.

## Parallelism

This version of conda-index continues indexing packages from other subdirs while
the main thread is writing `repodata.json`.

All `current_repodata.json` are generated in parallel. This may use a lot of ram
if `repodata.json` has tens of thousands of entries.

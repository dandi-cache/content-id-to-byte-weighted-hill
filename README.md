# DANDI Cache: `valid-nwb-file-to-byte-weighted-hill-numbers`

A mapping from the content ID of every valid, HDF5-backed NWB file on the DANDI archive to the byte-weighted Hill numbers of that file's datasets.

The set of valid NWB files is taken from the [`content-id-to-valid-nwb-file`](https://github.com/dandi-cache/content-id-to-valid-nwb-file) cache, restricted to the entries it marked `true`.
Only HDF5 assets are processed (Zarr-backed NWB stores are skipped).
Each HDF5 file is streamed directly from the public DANDI S3 bucket with [remfile](https://github.com/flatironinstitute/remfile) and read with [h5py](https://www.h5py.org/), and only its metadata is read.

## What is computed

The Hill numbers here are **byte-weighted**.
Each HDF5 dataset in the file is one category, and its weight is the storage HDF5 has allocated for it in the file, as `dataset.id.get_storage_size()` reports it.
That is the compressed size a reader transfers, not a count of objects or of elements.
Only the datasets that hold any storage take part.

Let $s_i > 0$ be the allocated storage bytes of dataset $i$, over the $n$ datasets with any storage, and let $p_i = s_i / \sum_j s_j$ be its share of their total.
Then

$$D_0 = n$$

$$D_1 = \exp\left(-\sum_i p_i \ln p_i\right)$$

$$D_2 = \frac{1}{\sum_i p_i^2}$$

$$D_\infty = \frac{1}{\max_i p_i}$$

Each is an effective number of datasets that the file's bytes are spread across, and $D_0 \ge D_1 \ge D_2 \ge D_\infty \ge 1$.
A file whose bytes sit almost entirely in one dataset has $D_1$, $D_2$ and $D_\infty$ close to 1, however many datasets it holds.

$D_0$ counts only datasets with storage.
A dataset with no allocated storage (an empty one, or one whose chunks were never written) is counted in `zero_storage` instead, so $D_0$ can be smaller than the count in [`valid-nwb-file-to-number-of-datasets`](https://github.com/dandi-cache/valid-nwb-file-to-number-of-datasets).
When no dataset holds any storage, `D0` is `0` and `D1`, `D2` and `D_inf` are `null`.

Every dataset is visited once.
The walk follows the file's hard links, counts a dataset reachable through several links once by its object address, and does not descend again into a group it has already walked.
Soft links are not followed, since the target of every soft link is also reached through hard links, and external links are skipped.
No data is read, and the walk does not iterate over chunks; for a chunked dataset, HDF5 reads the chunk index to sum the allocated sizes.

The same four numbers are also recorded over each dataset's logical (uncompressed) size, the number of elements times NumPy's size of one element, with a scalar counting as one element.
They come from the shape and type that opening a dataset already reads, so they cost no extra request.

| Field | Meaning |
| --- | --- |
| `D0`, `D1`, `D2`, `D_inf` | The byte-weighted Hill numbers above, over allocated storage. |
| `total_storage_bytes` | The allocated storage of all datasets in the file. |
| `datasets_walked` | The number of datasets visited. |
| `zero_storage` | The number of datasets with no allocated storage. |
| `D0_logical`, `D1_logical`, `D2_logical`, `D_inf_logical` | The same numbers over logical sizes, over the datasets with a logical size above zero. |
| `total_logical_bytes` | The logical size of all datasets in the file. |

Each line of the derivatives is a JSON object of the form:

```json
{"<content_id>": {"D0": 87, "D1": 1.2461168413191348, "D2": 1.0867441407338505, "D_inf": 1.0427778008633812, "total_storage_bytes": 34692026644, "datasets_walked": 87, "zero_storage": 0, "D0_logical": 87, "D1_logical": 1.9674081947274236, "D2_logical": 1.6000799571684068, "D_inf_logical": 1.3101447220097922, "total_logical_bytes": 44502771872}}
```

Values are stored at full double precision.

These are the numbers `hill_metrics` and `walk_file` compute in `analysis/access_vs_structure/byte_weighted_structure.py` of [dandi/s3-log-extraction](https://github.com/dandi/s3-log-extraction) at commit [`3f7de39`](https://github.com/dandi/s3-log-extraction/blob/3f7de390958478d4926b118a1e6766c770d38d55/analysis/access_vs_structure/byte_weighted_structure.py), run with `BYTE_WEIGHTED_SKIP_CHUNK_COUNT=1`.
They were checked against every one of the 3,557 files in its `byte_weighted.csv`.
`D0` and `total_storage_bytes` agree exactly, and `D1`, `D2` and `D_inf` to within floating-point rounding.

Updated frequently.

Primarily for use by developers.



## One-time use

If you only plan to use this cache infrequently or from disparate locations, you can directly download the latest version of the cache as a compressed [JSON Lines](https://jsonlines.org/) file from the `dist` branch.
Each line is a single-key object, `{"<content_id>": {...}}`, and each content ID appears once.

### Python API (recommended)

```python
import gzip
import json
import urllib.request

url = "https://raw.githubusercontent.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers/refs/heads/dist/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.jsonl.gz"
with urllib.request.urlopen(url) as response:
    lines = gzip.decompress(response.read()).decode("utf-8").splitlines()
valid_nwb_file_to_byte_weighted_hill_numbers = {key: value for line in lines if line for key, value in json.loads(line).items()}
```

### Save to file

```bash
curl https://raw.githubusercontent.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers/refs/heads/dist/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.jsonl.gz -o valid_nwb_file_to_byte_weighted_hill_numbers.jsonl.gz
```

### Outputs past 50 MiB

An output whose compressed file would pass 50 MiB, GitHub's warning size for one file, is published instead as a [Zarr](https://zarr.dev/) store, `derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr/`.
Its chunk files are gzip-compressed pieces of the same JSON Lines, each holding whole lines, so list them and read them in order.
[`valid-nwb-file-to-array-sizes`](https://github.com/dandi-cache/valid-nwb-file-to-array-sizes) is a cache published this way.

```python
import gzip, json, urllib.request

chunks = "https://api.github.com/repos/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers/contents/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr/stream/c?ref=dist"
files = sorted((entry["download_url"] for entry in json.load(urllib.request.urlopen(chunks))), key=lambda url: int(url.rsplit("/", 1)[1]))
valid_nwb_file_to_byte_weighted_hill_numbers = {key: value for url in files for line in gzip.decompress(urllib.request.urlopen(url).read()).decode().splitlines() if line for key, value in json.loads(line).items()}
```

Any Zarr library can also open the store over HTTP and fetch only the chunks it needs.

```python
import zarr  # pip install "zarr>=3" fsspec aiohttp

url = "https://raw.githubusercontent.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers/refs/heads/dist/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr"
stream = zarr.open_group(url, mode="r")["stream"]
first_chunk = stream[: stream.chunks[0]].tobytes().decode("utf-8")
```



## Repeated use

If you plan on using this cache regularly, clone the `derivatives` branch of this repository:

```bash
git clone --branch derivatives https://github.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers.git
```

Or, if you prefer [DataLad](https://www.datalad.org/):

```bash
datalad clone https://github.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers.git --branch derivatives
```

The `derivatives` branch also keeps the log of every update under `logs/`, next to the results it produced.

Then set up a CRON on your system to pull the latest version of the cache at your desired frequency.

For example, through `crontab -e`, add:

```bash
0 0 * * * git -C /path/to/valid-nwb-file-to-byte-weighted-hill-numbers pull
```

This will minimize data overhead by only loading the most recent changes.

Each output is a store on the `derivatives` branch, where it is the whole log, uncompacted, and plain text:

```python
import json, pathlib

chunks = sorted(pathlib.Path("valid-nwb-file-to-byte-weighted-hill-numbers/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr/stream/c").iterdir(), key=lambda path: int(path.name))
valid_nwb_file_to_byte_weighted_hill_numbers = {key: value for chunk in chunks for line in chunk.read_text().splitlines() if line for key, value in json.loads(line).items()}
```


## Reading the `derivatives` branch

Each output is kept on the `derivatives` branch as a [Zarr](https://zarr.dev/) v3 store of JSON Lines: a one-dimensional `uint8` array whose bytes are the lines, padded with newlines to the end of its last chunk.
A key recorded more than once keeps its last line, which the dictionary below does by itself.

```python
import json

import zarr  # zarr>=3, with fsspec and aiohttp to read over HTTP

url = "https://raw.githubusercontent.com/dandi-cache/valid-nwb-file-to-byte-weighted-hill-numbers/derivatives/derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr"
stream = zarr.open_group(url, mode="r")["stream"]
lines = stream[:].tobytes().decode("utf-8").splitlines()
valid_nwb_file_to_byte_weighted_hill_numbers = {key: value for line in lines if line for key, value in json.loads(line).items()}
```

Without Zarr, each chunk is a plain file of whole lines at `derivatives/valid_nwb_file_to_byte_weighted_hill_numbers.zarr/stream/c/<n>`, read in order of `n`.

"""The byte-weighted Hill numbers of every valid NWB file's datasets.

Each file is weighted by where its bytes are. Every HDF5 dataset is one category, its weight is the
storage HDF5 has allocated for it (`get_storage_size()`), and over the datasets holding any storage,
with p_i the share of dataset i in their total,

    D0 = the number of those datasets     D1 = exp(-sum p_i ln p_i)
    D2 = 1 / sum p_i^2                     D_inf = 1 / max p_i

D0 counts only datasets with storage, so it can be smaller than the number of datasets in the file.
The same four numbers are recorded over each dataset's logical (uncompressed) size as `*_logical`,
from the shape and element type that opening a dataset already reads, so they cost no request.

The walk visits each dataset once. It lists the file's links by name, depth first, keeps the hard
ones and counts an object reached by several of them once, by its address, which is the set of
objects `visititems` visits. A group reached a second time is not descended into again. Soft links
are not followed: the target of one is a path the walk reaches through hard links anyway, so
following them would add nothing but the risk of a cycle or of a path that leaves the file. External
links are skipped. No data is read and no chunk is iterated over here; for a chunked dataset HDF5
reads its chunk index to answer `get_storage_size()`.

As in `valid-nwb-file-to-cophenetic-index`, only HDF5 is read. The blob is opened straight from its
content ID, so a Zarr asset fails to open and is left for a later run rather than recorded.

Everything shared with the other caches -- the argument parsing, the logging, the frontier, the batch
cap, the child processes, the error logs, the output paths and testing mode -- comes from
`dandi_cache_utils`, which the runtime image carries.
"""

import math

import dandi_cache_utils as dandi_cache
import h5py

#: Seconds one file may take, from opening it to the last dataset's storage size.
#:
#: The slowest of some 5,600 files walked in validation took 36 minutes, a file whose chunk indexes
#: HDF5 reads over HTTP one node at a time. This is for a read that hangs, not a slow file. A file
#: past it is left unrecorded and retried by a later run.
WALK_TIMEOUT_SECONDS = 90 * 60

#: Files walked at once. A walk spends nearly all of its time waiting on HTTP reads of one file's
#: metadata, in a child process of its own, so several at a time cut a batch's wall-clock time
#: without loading the runner's four cores. `remfile` caps its cache at 1 GB per file, so eight
#: children stay well inside a 16 GB runner even when all of them are walking large files.
WORKERS = 8


def dataset_sizes(content_id: str, /) -> list[tuple[int, int]]:
    """`(storage_bytes, logical_bytes)` of every dataset in one HDF5 blob, each once. Runs in a child process."""
    h5py_file, _remote_file = dandi_cache.nwb.open_hdf5(dandi_cache.s3.blob_url(content_id))
    sizes = []
    with h5py_file:
        link_paths: list[str] = []
        h5py_file.visit_links(link_paths.append)
        seen_addresses: set[int] = set()
        for path in link_paths:
            link = h5py_file.id.links.get_info(path.encode("utf-8"))
            if link.type != h5py.h5l.TYPE_HARD or link.u in seen_addresses:
                continue
            seen_addresses.add(link.u)
            node = h5py_file[path]
            if isinstance(node, h5py.Dataset):
                sizes.append((int(node.id.get_storage_size()), logical_bytes(node)))
    return sizes


def logical_bytes(dataset, /) -> int:
    """Elements times NumPy's size of one element; a scalar or empty dataspace counts as one element."""
    shape = dataset.shape
    itemsize = dataset.dtype.itemsize
    return math.prod(shape) * itemsize if shape else itemsize


def hill_numbers(sizes: list[int], /) -> dict:
    """D0, D1, D2 and D_inf of the shares of the nonzero sizes; D0 is 0 and the rest null when none is."""
    nonzero = [size for size in sizes if size > 0]
    if not nonzero:
        return {"D0": 0, "D1": None, "D2": None, "D_inf": None}

    # Exactly rounded sums, so the numbers do not depend on the order the walk met the datasets in.
    total = math.fsum(nonzero)
    shares = [size / total for size in nonzero]
    numbers = {
        "D0": len(nonzero),
        "D1": math.exp(-math.fsum(share * math.log(share) for share in shares)),
        "D2": 1 / math.fsum(share * share for share in shares),
        "D_inf": total / max(nonzero),
    }
    return numbers


def measure_file(content_id: str, item) -> dict:
    """Walk one file in a child process and summarize its datasets' sizes."""
    item.stage = "reading the NWB file"
    # Spawned rather than forked: with `WORKERS` threads running, a forked child could inherit a lock
    # another thread held at that moment, still held, and hang on it until the timeout.
    sizes = dandi_cache.run_isolated(
        dataset_sizes,
        arguments=(content_id,),
        timeout_seconds=WALK_TIMEOUT_SECONDS,
        start_method="spawn",
    )
    storage = [storage_bytes for storage_bytes, _ in sizes]
    logical = [logical_size for _, logical_size in sizes]

    record = hill_numbers(storage)
    record["total_storage_bytes"] = sum(storage)
    record["datasets_walked"] = len(sizes)
    record["zero_storage"] = sum(1 for storage_bytes in storage if storage_bytes == 0)
    record.update({f"{name}_logical": value for name, value in hill_numbers(logical).items()})
    record["total_logical_bytes"] = sum(logical)
    return record


def describe(record: dict, /) -> str:
    """The per-file progress line."""
    d1 = "null" if record["D1"] is None else f"{record['D1']:.4f}"
    return f"D0 {record['D0']}, D1 {d1}, {record['total_storage_bytes'] / 1e9:.2f} GB stored"


def main() -> None:
    dataset, arguments = dandi_cache.open_dataset()

    # Only the assets the upstream cache marked valid are measured.
    validity = dataset.read_input()
    valid_content_ids = [content_id for content_id, is_valid in validity.items() if is_valid is True]

    dandi_cache.run_incremental_update(
        dataset,
        candidates=valid_content_ids,
        process=measure_file,
        limit=dataset.limit(arguments.limit),
        # These files were already opened successfully upstream, so a failure here is almost always
        # transient. Leave the item for a later run rather than recording a wrong value.
        on_failure=dandi_cache.SKIP,
        stages={"reading the NWB file": "file_read_errors.txt"},
        describe=describe,
        checkpoint_every=200,
        workers=WORKERS,
    )


if __name__ == "__main__":
    main()

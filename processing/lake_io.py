"""
Lake I/O for the Azure-native fallback pipeline (no Spark).

One abstraction over two backends:
  * Azure:  ADLS Gen2 through adlfs + DefaultAzureCredential (managed identity in
            the Function via AZURE_CLIENT_ID, `az login` on a laptop). No keys.
  * Local:  a plain folder (LAKE_LOCAL_ROOT) - used by tests and dry runs.

Paths are always "<container>/<path>", e.g. "silver/payments".
Tables are Hive-partitioned Parquet: <table>/purchase_year=YYYY/purchase_month=M/*.parquet
"""
from __future__ import annotations

import io
import json
import os
import threading
from dataclasses import dataclass, field
from typing import Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

PARTITION_COLS = ["purchase_year", "purchase_month"]
PARTITION_SCHEMA = pa.schema([("purchase_year", pa.int32()), ("purchase_month", pa.int32())])
HIVE = ds.partitioning(PARTITION_SCHEMA, flavor="hive")


# --------------------------------------------------------------------------- #
# Byte counting (for "bytes scanned" evidence in the SQL endpoint)
# --------------------------------------------------------------------------- #
@dataclass
class ReadCounter:
    bytes_read: int = 0
    files_opened: set = field(default_factory=set)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def add(self, path: str, n: int) -> None:
        with self._lock:
            self.bytes_read += n
            self.files_opened.add(path)


class _CountingFile:
    """Wraps a file object and counts every byte returned by read()."""

    def __init__(self, f, path: str, counter: ReadCounter):
        self._f, self._path, self._counter = f, path, counter

    def read(self, n: int = -1):
        data = self._f.read(n)
        self._counter.add(self._path, len(data))
        return data

    def __getattr__(self, name):
        if name == "readinto":  # force pyarrow to go through read() so bytes are counted
            raise AttributeError(name)
        return getattr(self._f, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._f.close()


class _CountingHandler(pafs.FSSpecHandler):
    def __init__(self, fs, counter: ReadCounter):
        super().__init__(fs)
        self._counter = counter

    def open_input_file(self, path):
        return pa.PythonFile(_CountingFile(self.fs.open(path, mode="rb"), path, self._counter), mode="r")

    def open_input_stream(self, path):
        return pa.PythonFile(_CountingFile(self.fs.open(path, mode="rb"), path, self._counter), mode="r")


# --------------------------------------------------------------------------- #
# Lake
# --------------------------------------------------------------------------- #
class Lake:
    def __init__(self, fsspec_fs, root: str = "", counter: ReadCounter | None = None):
        self.fsspec = fsspec_fs
        self.root = root.rstrip("/")
        self.counter = counter
        handler = _CountingHandler(fsspec_fs, counter) if counter else pafs.FSSpecHandler(fsspec_fs)
        self.pafs = pafs.PyFileSystem(handler)

    # -- construction -------------------------------------------------------
    @classmethod
    def from_env(cls, count_reads: bool = False) -> "Lake":
        counter = ReadCounter() if count_reads else None
        local_root = os.getenv("LAKE_LOCAL_ROOT", "").strip()
        if local_root:
            import fsspec

            return cls(fsspec.filesystem("file"), os.path.abspath(local_root), counter)

        account = os.getenv("LAKE_ACCOUNT_NAME", "").strip()
        if not account:
            raise RuntimeError("Set LAKE_ACCOUNT_NAME (Azure) or LAKE_LOCAL_ROOT (local test).")
        import adlfs

        # anon=False -> adlfs uses azure.identity.aio.DefaultAzureCredential
        # (managed identity in Azure via AZURE_CLIENT_ID; az login locally).
        fs = adlfs.AzureBlobFileSystem(account_name=account, anon=False)
        return cls(fs, "", counter)

    def p(self, path: str) -> str:
        path = path.strip("/")
        return f"{self.root}/{path}" if self.root else path

    # -- raw files ------------------------------------------------------------
    def exists(self, path: str) -> bool:
        return self.fsspec.exists(self.p(path))

    def read_bytes(self, path: str) -> bytes:
        with self.fsspec.open(self.p(path), "rb") as f:
            return f.read()

    def read_json(self, path: str) -> dict:
        return json.loads(self.read_bytes(path).decode("utf-8"))

    def write_bytes(self, path: str, data: bytes) -> None:
        full = self.p(path)
        parent = full.rsplit("/", 1)[0]
        if self.root:  # local fs needs the folder; blob storage creates it implicitly
            self.fsspec.makedirs(parent, exist_ok=True)
        with self.fsspec.open(full, "wb") as f:
            f.write(data)

    def write_json(self, path: str, obj: dict) -> None:
        self.write_bytes(path, json.dumps(obj, indent=2, default=str).encode("utf-8"))

    def read_csv_str(self, path: str) -> pd.DataFrame:
        """Read a CSV keeping every value as a string (validation decides types)."""
        return pd.read_csv(io.BytesIO(self.read_bytes(path)), dtype=str, keep_default_na=False)

    def delete_dir(self, path: str) -> None:
        full = self.p(path)
        if self.fsspec.exists(full):
            self.fsspec.rm(full, recursive=True)

    # -- partitioned tables ---------------------------------------------------
    def table_files(self, table_path: str) -> dict[str, int]:
        """{file path: size in bytes} for every Parquet file of a table (listing only, no reads)."""
        full = self.p(table_path)
        if not self.fsspec.exists(full):
            return {}
        found = self.fsspec.find(full, detail=True)
        return {path: int(info.get("size") or 0) for path, info in found.items() if path.endswith(".parquet")}

    def dataset(self, table_path: str) -> ds.Dataset | None:
        files = sorted(self.table_files(table_path))
        if not files:
            return None
        return ds.dataset(files, filesystem=self.pafs, format="parquet",
                          partitioning=HIVE, partition_base_dir=self.p(table_path))

    def read_table(self, table_path: str) -> pd.DataFrame:
        dset = self.dataset(table_path)
        if dset is None:
            return pd.DataFrame()
        return dset.to_table().to_pandas()

    def write_partitions(self, table_path: str, table: pa.Table,
                         partitions: Iterable[tuple[int, int]] | None = None,
                         full_rewrite: bool = False) -> None:
        """
        Replace partitions safely.
        full_rewrite=True  -> delete the whole table folder, write everything.
        partitions=[...]   -> delete exactly those partition folders (even if they end up empty),
                              then write the rows of `table` that fall in them.
        """
        full = self.p(table_path)
        if full_rewrite:
            self.delete_dir(table_path)
        else:
            for year, month in partitions or []:
                self.delete_dir(f"{table_path}/purchase_year={year}/purchase_month={month}")
        if table.num_rows == 0:
            return
        if self.root:
            self.fsspec.makedirs(full, exist_ok=True)
        ds.write_dataset(
            table,
            base_dir=full,
            filesystem=self.pafs,
            format="parquet",
            partitioning=HIVE,
            existing_data_behavior="delete_matching",
            basename_template="part-{i}.parquet",
        )

    def write_parquet_file(self, path: str, table: pa.Table) -> None:
        buf = io.BytesIO()
        pq.write_table(table, buf)
        self.write_bytes(path, buf.getvalue())

import polars as pl
import arcticdb

ac = arcticdb.Arctic("lmdb://test")
if ac.has_library("test_streaming"):
    ac.delete_library("test_streaming")

opts = arcticdb.LibraryOptions(rows_per_segment=10)
lib = ac.get_library("test_streaming", create_if_missing=True, library_options=opts)

df = pl.DataFrame({"index": pl.from_epoch(range(100), time_unit="ns"), "a": range(100)})

lib.write("test", df, index_column=True)

generator = lib.read_streaming_experimental("test", prefetch_rows=0)

for data in generator:
    print(data)

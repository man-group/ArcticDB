import sys
import pytest
import pytz
import os

if sys.version_info >= (3, 9):
    import zoneinfo
from packaging import version
import pandas as pd
import numpy as np
import pyarrow as pa
import polars as pl
from polars.testing import assert_frame_equal as polars_assert_frame_equal
from arcticdb import QueryBuilder, LibraryOptions
from arcticdb.util.test import assert_frame_equal, assert_frame_equal_with_arrow, merge, config_context
from arcticdb.version_store._string_dtype import _use_pyarrow_strings_in_pandas
from arcticdb.version_store.library import MergeStrategy, MergeAction
from arcticdb.options import ModifiableEnterpriseLibraryOption, OutputFormat
from arcticdb.toolbox.library_tool import LibraryTool
from tests.util.mark import ARCTICDB_USING_CONDA, MACOS_WHEEL_BUILD, VENV_COMPAT_TESTS_MARK, ZONE_INFO_MARK
from arcticdb_ext.tools import StorageMover
from arcticdb_ext.types import IndexKind

from arcticdb.util.venv import CompatLibrary

if ARCTICDB_USING_CONDA:
    pytest.skip("These tests rely on pip based environments", allow_module_level=True)

if MACOS_WHEEL_BUILD:
    pytest.skip("We don't have previous versions of arcticdb pypi released for MacOS", allow_module_level=True)


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="Pending public release of py3.14 wheels")
def test_comp_venv_loading_path(latest_venv, tmp_path_factory):  # adb version doesn't matter here
    dir = tmp_path_factory.mktemp("comp_venv_loading_path")
    python_path = os.path.join(dir, "run.py")
    python_commands = [
        f"import sys",
        f"import os",
        f"assert os.getcwd() == {repr(str(latest_venv.path))}",
        f"assert sys.path[1] == {repr(str(latest_venv.path))}",
        f"assert sys.path[0] == {repr(str(dir))}",
    ]
    with open(python_path, "w") as python_file:
        python_file.write("\n".join(python_commands))
    latest_venv.execute_python_file(python_path)


def test_compat_write_read(old_venv_and_arctic_uri, lib_name, any_output_format):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame({"col": [1, 2, 3]})
        df_2 = pd.DataFrame({"col": [4, 5, 6]})

        # Write to library using current version
        with compat.current_version() as curr:
            curr.lib.write(sym, df)

        # Check that dataframe is readable in old version and is unchanged
        compat.old_lib.assert_read(sym, df)

        # Write new version with old library
        compat.old_lib.write(sym, df_2)

        # Check that latest version is readable in current version
        with compat.current_version() as curr:
            read_df = curr.lib.read(sym, output_format=any_output_format).data
            assert_frame_equal_with_arrow(read_df, df_2)


@pytest.mark.parametrize("old_venv", [pytest.param("7.0.0", marks=VENV_COMPAT_TESTS_MARK)], indirect=True)
def test_compat_arrow_source_format(old_venv_and_arctic_uri, lib_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        # 7.0.0 did not record the source format, so its Arrow writes read back as Polars
        compat.old_lib.execute(
            [
                "import polars as pl",
                "import pyarrow as pa",
                "lib.write('polars', pl.DataFrame({'a': [1, 2, 3]}))",
                "lib.write('pyarrow', pa.table({'a': pa.array([1, 2, 3], pa.int64())}))",
                "lib.write('chunked_array', pa.chunked_array([[1, 2], [3]]))",
            ]
        )
        with compat.current_version() as curr:
            expected = pl.DataFrame({"a": [1, 2, 3]})
            polars_assert_frame_equal(curr.lib.read("polars").data, expected)
            polars_assert_frame_equal(curr.lib.read("pyarrow").data, expected)
            assert type(curr.lib.read("chunked_array").data) is pl.Series
            curr.lib.write("current_polars", expected)
            curr.lib.write("current_pyarrow", expected.to_arrow())

        # 7.0.0 ignores the source format the current version records
        compat.old_lib.execute(
            [
                "import polars as pl",
                "import pyarrow as pa",
                "from polars.testing import assert_frame_equal",
                "expected = pl.DataFrame({'a': [1, 2, 3]})",
                "assert_frame_equal(lib.read('current_polars', output_format='polars').data, expected)",
                "assert lib.read('current_pyarrow', output_format='pyarrow').data.equals(expected.to_arrow())",
            ]
        )


def test_modify_old_library_option_with_current(old_venv_and_arctic_uri, lib_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame({"col": [1, 2, 3]})
        df_2 = pd.DataFrame({"col": [4, 5, 6]})

        # Create library using old version and write to it
        compat.old_lib.write(sym, df)
        compat.old_lib.assert_read(sym, df)

        # Enable replication and background_deletion with current version
        with compat.current_version() as curr:
            expected_cfg = LibraryTool.read_unaltered_lib_cfg(curr.ac._library_manager, lib_name)
            expected_cfg.lib_desc.version.write_options.delayed_deletes = True
            expected_cfg.lib_desc.version.write_options.sync_passive.enabled = True

            curr.ac.modify_library_option(curr.lib, ModifiableEnterpriseLibraryOption.REPLICATION, True)
            curr.ac.modify_library_option(curr.lib, ModifiableEnterpriseLibraryOption.BACKGROUND_DELETION, True)

            cfg_after_modification = LibraryTool.read_unaltered_lib_cfg(curr.ac._library_manager, lib_name)
            assert cfg_after_modification == expected_cfg

        # We should still be able to read and write with the old version
        compat.old_lib.assert_read(sym, df)
        compat.old_lib.write(sym, df_2)
        compat.old_lib.assert_read(sym, df_2)

        # We verify that cfg is still what we expect after operations from old_venv
        with compat.current_version() as curr:
            cfg_after_use = LibraryTool.read_unaltered_lib_cfg(curr.ac._library_manager, lib_name)
            assert cfg_after_use == expected_cfg


def test_compat_old_client_reads_pickle_on_failure_of_library_created_with_current(old_venv_and_arctic_uri, lib_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    if (arctic_uri.startswith("s3") or arctic_uri.startswith("azure")) and "1.6.2" in old_venv.version:
        pytest.skip("Reading the new library on s3 or azure with 1.6.2 requires some work arounds")
    with CompatLibrary(old_venv, arctic_uri, lib_name, create_with_current_version=True) as compat:
        # Old clients read WriteOptions.pickle_on_failure from the library config in Library.write
        compat.old_lib.execute(
            [
                "assert lib._nvs._lib_cfg.lib_desc.version.write_options.pickle_on_failure is False",
                "df = pd.DataFrame([[1]], columns=[pd.Timestamp(0)])",
                """
try:
    lib.write('sym', df)
except Exception:
    pass
else:
    raise AssertionError('Write must not fall back to pickling')
""",
                "assert not lib.has_symbol('sym')",
            ]
        )


def test_compat_old_client_respects_use_norm_failure_handler_known_types_set_with_current(
    old_venv_and_arctic_uri, lib_name
):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    if (arctic_uri.startswith("s3") or arctic_uri.startswith("azure")) and "1.6.2" in old_venv.version:
        pytest.skip("Reading the new library on s3 or azure with 1.6.2 requires some work arounds")
    with CompatLibrary(old_venv, arctic_uri, lib_name, create_with_current_version=True) as compat:
        with compat.current_version() as curr:
            cfg = LibraryTool.read_unaltered_lib_cfg(curr.ac._library_manager, lib_name)
            cfg.lib_desc.version.use_norm_failure_handler_known_types = True
            curr.ac._library_manager.write_library_config(cfg, lib_name)

        # The old client wraps the native normalizers in a pickling fallback when the library option is set
        compat.old_lib.execute(
            [
                "assert lib._nvs._lib_cfg.lib_desc.version.use_norm_failure_handler_known_types is True",
                "df = pd.DataFrame([[1]], columns=[pd.Timestamp(0)])",
                "lib._nvs.write('sym', df)",
                "pd.testing.assert_frame_equal(lib._nvs.read('sym').data, df)",
            ]
        )


def test_pandas_pickling(pandas_v1_venv, s3_ssl_disabled_storage, lib_name, any_output_format):
    arctic_uri = s3_ssl_disabled_storage.arctic_uri
    with CompatLibrary(pandas_v1_venv, arctic_uri, lib_name) as compat:
        # Create library using old version and write pickled Pandas 1 metadata
        compat.old_ac.execute([f"""
from packaging import version
pandas_version = version.parse(pd.__version__)
assert pandas_version < version.Version("2.0.0")
df = pd.DataFrame({{"a": [1, 2, 3]}})
idx = pd.Int64Index([1, 2, 3])
df.index = idx
lib = ac.get_library("{lib_name}")
lib.write("sym", df, metadata={{"abc": df}})
"""])

        pandas_version = version.parse(pd.__version__)
        assert pandas_version >= version.Version("2.0.0")
        # Check we can read with Pandas 2
        with compat.current_version() as curr:
            sym = "sym"
            read_df = curr.lib.read(sym, output_format=any_output_format).metadata["abc"]
            expected_df = pd.DataFrame({"a": [1, 2, 3]})
            idx = pd.Index([1, 2, 3], dtype="int64")
            expected_df.index = idx
            # The pickle was written by Pandas 1, so its columns index is object whatever future.infer_string
            # would infer for a frame built here.
            expected_df.columns = expected_df.columns.astype(object)
            assert_frame_equal(read_df, expected_df)


def test_compat_snapshot_metadata_read_write(old_venv_and_arctic_uri, lib_name):
    # Before v4.5.0 and after v5.2.1 we save metadata directly on the snapshot's segment header and we need to make
    # sure we can read snapshot metadata written by those versions, and that those versions can read snapshot metadata
    # written by the latest version.
    old_venv, arctic_uri = old_venv_and_arctic_uri

    adb_version = version.Version(old_venv.version)
    if version.Version("4.5.0") <= adb_version <= version.Version("5.2.1"):
        pytest.skip(
            reason="Versions between 4.5.0 and 5.2.1 store snapshot metadata in timeseries descriptor which is incompatible with any other versions"
        )
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame({"col": [1, 2, 3]})
        snap_meta = {"key": "value"}
        snap = "snap"

        # Write snapshot metadata using current version
        with compat.current_version() as curr:
            curr.lib.write(sym, df)
            curr.lib.snapshot(snap, metadata=snap_meta)

        # Check we can read the snapshot metadata with an old client, and write snapshot metadata with the old client
        compat.old_lib.execute(["""
snaps = lib.list_snapshots()
meta = snaps["snap"]
assert meta is not None
assert meta == {"key": "value"}
lib.snapshot("old_snap", metadata={"old_key": "old_value"})
"""])

        # Check the modern client can read the snapshot metadata written by the old client
        with compat.current_version() as curr:
            snaps = curr.lib.list_snapshots()
            meta = snaps["old_snap"]
            assert meta == {"old_key": "old_value"}


def test_compat_snapshot_metadata_read(old_venv_and_arctic_uri, lib_name):
    # Between v4.5.0 and v5.2.1 we saved this metadata on the timeseries_descriptor user_metadata field
    # and we need to keep support for reading data serialized like that.
    # It was not possible to add support for those versions reading snapshot metadata written by current versions.
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame({"col": [1, 2, 3]})

        # Write snapshot metadata using current version
        with compat.current_version() as curr:
            curr.lib.write(sym, df)

        # Check we can read the snapshot metadata with an old client, and write snapshot metadata with the old client
        compat.old_lib.execute(["""
snaps = lib.list_snapshots()
lib.snapshot("old_snap", metadata={"old_key": "old_value"})
"""])

        # Check the modern client can read the snapshot metadata written by the old client
        with compat.current_version() as curr:
            snaps = curr.lib.list_snapshots()
            meta = snaps["old_snap"]
            assert meta == {"old_key": "old_value"}


@ZONE_INFO_MARK
@pytest.mark.parametrize("zone_name", ["UTC", "America/New_York"])
def test_compat_timestamp_metadata(old_venv_and_arctic_uri, lib_name, zone_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame({"col": [1]})
        timestamp_no_tz = pd.Timestamp(2025, 1, 1)
        timestamp_pytz = pd.Timestamp(2025, 1, 1, tz=pytz.timezone(zone_name))
        timestamp_zoneinfo = pd.Timestamp(2025, 1, 1, tz=zoneinfo.ZoneInfo(zone_name))

        # Write two versions with old arctic:
        # v0 - no timezone
        # v1 - pytz
        compat.old_lib.execute(
            [f"""
import pytz
timestamp_no_tz = pd.Timestamp(year=2025, month=1, day=1)
timestamp_pytz = pd.Timestamp(year=2025, month=1, day=1, tz=pytz.timezone({repr(zone_name)}))
lib.write({repr(sym)}, df, metadata=timestamp_no_tz)
lib.write_metadata({repr(sym)}, timestamp_pytz)
assert lib.read_metadata({repr(sym)}, as_of=0).metadata == timestamp_no_tz
assert lib.read_metadata({repr(sym)}, as_of=1).metadata == timestamp_pytz
"""],
            dfs={"df": df},
        )

        # Write 3 more versions with current arctic:
        # v2 - no timezone
        # v3 - pytz
        # v4 - zoneinfo
        with compat.current_version() as curr:
            lib = curr.lib
            assert lib.read_metadata(sym, as_of=0).metadata == timestamp_no_tz
            assert lib.read_metadata(sym, as_of=1).metadata == timestamp_pytz
            lib.write_metadata(sym, timestamp_no_tz)  # v2
            lib.write_metadata(sym, timestamp_pytz)  # v3
            lib.write_metadata(sym, timestamp_zoneinfo)  # v4
            assert lib.read_metadata(sym, as_of=2).metadata == timestamp_no_tz
            assert lib.read_metadata(sym, as_of=3).metadata == timestamp_pytz
            assert lib.read_metadata(sym, as_of=4).metadata == timestamp_pytz

        compat.old_lib.execute([f"""
import pytz
timestamp_no_tz = pd.Timestamp(year=2025, month=1, day=1)
timestamp_pytz = pd.Timestamp(year=2025, month=1, day=1, tz=pytz.timezone({repr(zone_name)}))
assert lib.read_metadata({repr(sym)}, as_of=2).metadata == timestamp_no_tz
assert lib.read_metadata({repr(sym)}, as_of=3).metadata == timestamp_pytz
assert lib.read_metadata({repr(sym)}, as_of=4).metadata == timestamp_pytz
"""])


def test_compat_read_incomplete(old_venv_and_arctic_uri, lib_name, any_output_format):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df = pd.DataFrame(
            {
                "col": np.arange(10),
                "float_col": np.arange(10, dtype=np.float64),
                "str_col": [f"str_{i}" for i in range(10)],
            },
            pd.date_range("2024-01-01", periods=10),
        )
        df_1 = df.iloc[:8]
        df_2 = df.iloc[8:]

        if version.Version(old_venv.version) >= version.Version("5.1.0"):
            # In version 5.1.0 (with commit a3b7545) we moved the streaming incomplete python API to the library tool.
            compat.old_lib.execute(
                ["""
lib_tool = lib._dev_tools.library_tool()
lib_tool.append_incomplete("sym", df_1)
lib_tool.append_incomplete("sym", df_2)
"""],
                dfs={"df_1": df_1, "df_2": df_2},
            )
        else:
            compat.old_lib.execute(
                ["""
lib._nvs.append("sym", df_1, incomplete=True)
lib._nvs.append("sym", df_2, incomplete=True)
"""],
                dfs={"df_1": df_1, "df_2": df_2},
            )

        with compat.current_version() as curr:
            curr.lib._nvs.set_output_format(any_output_format)
            read_df = curr.lib._nvs.read(sym, date_range=(None, None), incomplete=True).data
            assert_frame_equal_with_arrow(read_df, df)

            read_df = curr.lib._nvs.read(sym, date_range=(None, None), incomplete=True, columns=["float_col"]).data
            assert_frame_equal_with_arrow(read_df, df[["float_col"]])

            read_df = curr.lib._nvs.read(
                sym, date_range=(None, None), incomplete=True, columns=["float_col", "str_col"]
            ).data
            assert_frame_equal_with_arrow(read_df, df[["float_col", "str_col"]])

            read_df = curr.lib._nvs.read(
                sym,
                date_range=(pd.Timestamp(2024, 1, 5), pd.Timestamp(2024, 1, 9)),
                incomplete=True,
                columns=["float_col", "str_col"],
            ).data
            assert_frame_equal_with_arrow(read_df, df[["float_col", "str_col"]].iloc[4:9])


def test_storage_mover_clone_old_library(old_venv_and_arctic_uri, lib_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    dst_lib_name = f"{lib_name}_dst"
    with CompatLibrary(old_venv, arctic_uri, [lib_name, dst_lib_name]) as compat:
        df = pd.DataFrame({"col": [1, 2, 3]})
        df_2 = pd.DataFrame({"col": [4, 5, 6]})
        sym = "a"

        compat.old_libs[lib_name].write(sym, df)
        compat.old_libs[lib_name].write(sym, df_2)

        with compat.current_version() as curr:
            src_lib = curr.ac.get_library(lib_name)
            dst_lib = curr.ac.get_library(dst_lib_name)
            s = StorageMover(src_lib._nvs._library, dst_lib._nvs._library)
            s.clone_all_keys_for_symbol(sym, 1000)
            assert_frame_equal(src_lib.read(sym).data, dst_lib.read(sym).data)

        if (arctic_uri.startswith("s3") or arctic_uri.startswith("azure")) and "1.6.2" in old_venv.version:
            pytest.skip("Reading the new library on s3 or azure with 1.6.2 requires some work arounds")

        # Make sure that we can read the new lib with the old version
        compat.old_libs[dst_lib_name].assert_read(sym, df_2)


def test_compat_resample_updated_data(old_venv_and_arctic_uri, lib_name):
    # There was a bug where data written using update and old versions of ArcticDB produced data keys where the
    # end_index value was not 1 nanosecond larger than the last index value in the segment (as it should be), but
    # instead contained the start of the date_range passed into the update call. This violated an assumption in the
    # ResampleClause that all calls to ResampleClause::process would have at least one bucket to process, as
    # structure_for_processing assumed that the end_index value in a data key was accurate. This is a nonreg test to
    # prove this is fixed
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df_0 = pd.DataFrame(
            {"col": [0, 0]}, index=[pd.Timestamp("2025-01-02 00:02:00"), pd.Timestamp("2025-01-03 00:01:00")]
        )
        df_1 = pd.DataFrame(
            {"col": [1, 1]}, index=[pd.Timestamp("2025-01-03 00:04:00"), pd.Timestamp("2025-01-04 00:01:00")]
        )
        df_2 = pd.DataFrame(
            {"col": [2, 2]}, index=[pd.Timestamp("2025-01-05 22:00:00"), pd.Timestamp("2025-01-05 23:00:00")]
        )
        # Write to library using old version
        compat.old_lib.write(sym, df_0)
        compat.old_lib.update(sym, df_1, '(pd.Timestamp("2025-01-03 00:01:00"), None)')
        compat.old_lib.update(sym, df_2, '(pd.Timestamp("2025-01-04 00:01:00"), None)')

        # Resample using current version
        with compat.current_version() as curr:
            q = (
                QueryBuilder()
                .date_range((pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-04 23:59")))
                .resample("1D")
                .agg({"col": "sum"})
            )
            received_df = curr.lib.read(sym, query_builder=q).data
            expected_df = (
                curr.lib.read(sym, date_range=(pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-04 23:59")))
                .data.resample("1D")
                .agg({"col": "sum"})
            )
            assert_frame_equal(expected_df, received_df)


def test_compat_update_old_updated_data(pandas_v1_venv, s3_ssl_disabled_storage, lib_name):
    # There was a bug where data written using update and old versions of ArcticDB produced data keys where the
    # end_index value was not 1 nanosecond larger than the last index value in the segment (as it should be), but
    # instead contained the start of the date_range passed into the update call.
    # We want to verify updating such data works fine.
    arctic_uri = s3_ssl_disabled_storage.arctic_uri
    with CompatLibrary(pandas_v1_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df_0 = pd.DataFrame(
            {"col": [0, 0]}, index=[pd.Timestamp("2025-01-02 00:02:00"), pd.Timestamp("2025-01-03 00:01:00")]
        )
        df_1 = pd.DataFrame(
            {"col": [1, 1]}, index=[pd.Timestamp("2025-01-03 00:04:00"), pd.Timestamp("2025-01-04 00:01:00")]
        )
        df_2 = pd.DataFrame(
            {"col": [2, 2]}, index=[pd.Timestamp("2025-01-05 22:00:00"), pd.Timestamp("2025-01-05 23:00:00")]
        )
        # Write to library using old version
        compat.old_lib.write(sym, df_0)
        compat.old_lib.update(sym, df_1, '(pd.Timestamp("2025-01-03 00:00:00"), None)')
        compat.old_lib.update(sym, df_2, '(pd.Timestamp("2025-01-04 00:00:00"), None)')

        # Resample using current version
        with compat.current_version() as curr:
            index_df = curr.lib._nvs.read_index(sym)
            # We verify the first two rows in the latest index have the broken behavior from the old version.
            assert len(index_df) == 3
            assert index_df["end_index"].iloc[0] == pd.Timestamp("2025-01-03 00:00:00")
            assert index_df["end_index"].iloc[1] == pd.Timestamp("2025-01-04 00:00:00")
            assert index_df["end_index"].iloc[2] == pd.Timestamp("2025-01-05 23:00:00") + pd.Timedelta(1, unit="ns")

            df_update = pd.DataFrame(
                {"col": [3, 3]}, index=[pd.Timestamp("2025-01-02 00:14:00"), pd.Timestamp("2025-01-04 00:00:00")]
            )
            curr.lib.update(sym, df_update)

            index_df = curr.lib._nvs.read_index(sym)
            # After the update intersecting problematic range update ranges are correct
            assert len(index_df) == 3
            assert index_df["end_index"].iloc[0] == pd.Timestamp("2025-01-02 00:02:00") + pd.Timedelta(1, unit="ns")
            assert index_df["end_index"].iloc[1] == pd.Timestamp("2025-01-04 00:00:00") + pd.Timedelta(1, unit="ns")
            assert index_df["end_index"].iloc[2] == pd.Timestamp("2025-01-05 23:00:00") + pd.Timedelta(1, unit="ns")

            result_df = curr.lib.read(sym).data
            expected_df = pd.DataFrame(
                {"col": [0, 3, 3, 2, 2]},
                index=[
                    pd.Timestamp("2025-01-02 00:02:00"),
                    pd.Timestamp("2025-01-02 00:14:00"),
                    pd.Timestamp("2025-01-04 00:00:00"),
                    pd.Timestamp("2025-01-05 22:00:00"),
                    pd.Timestamp("2025-01-05 23:00:00"),
                ],
            )
            assert_frame_equal(result_df, expected_df)


@pytest.mark.parametrize(
    "date_range",
    [
        (
            pd.Timestamp("2025-01-02 10:00:00"),
            pd.Timestamp("2025-01-02 12:00:00"),
        ),  # Empty result within problematic range
        (pd.Timestamp("2025-01-02 10:00:00"), None),  # Intersects problematic range at beginning
        (None, pd.Timestamp("2025-01-03 10:00:00")),  # Intersects with problematic range at end
    ],
)
@pytest.mark.parametrize("use_query_builder", [True, False])
def test_compat_date_range_old_updated_data(
    pandas_v1_venv, s3_ssl_disabled_storage, lib_name, date_range, use_query_builder, any_output_format
):
    # There was a bug where data written using update and old versions of ArcticDB produced data keys where the
    # end_index value was not 1 nanosecond larger than the last index value in the segment (as it should be), but
    # instead contained the start of the date_range passed into the update call.
    # We want to verify reading date range of the old broken end index values works.
    arctic_uri = s3_ssl_disabled_storage.arctic_uri
    with CompatLibrary(pandas_v1_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df_0 = pd.DataFrame(
            {"col": [0, 0]}, index=[pd.Timestamp("2025-01-02 00:02:00"), pd.Timestamp("2025-01-03 00:01:00")]
        )
        df_1 = pd.DataFrame(
            {"col": [1, 1]}, index=[pd.Timestamp("2025-01-03 00:04:00"), pd.Timestamp("2025-01-04 00:01:00")]
        )
        df_2 = pd.DataFrame(
            {"col": [2, 2]}, index=[pd.Timestamp("2025-01-05 22:00:00"), pd.Timestamp("2025-01-05 23:00:00")]
        )
        # Write to library using old version
        compat.old_lib.write(sym, df_0)
        compat.old_lib.update(sym, df_1, '(pd.Timestamp("2025-01-03 00:00:00"), None)')
        compat.old_lib.update(sym, df_2, '(pd.Timestamp("2025-01-04 00:00:00"), None)')

        expected_df = pd.concat([df_0.iloc[:1], df_1.iloc[:1], df_2])
        filter_after_start = expected_df.index >= date_range[0] if date_range[0] else True
        filter_before_end = expected_df.index <= date_range[1] if date_range[1] else True
        expected_df = expected_df[filter_after_start & filter_before_end]

        # Resample using current version
        with compat.current_version() as curr:
            index_df = curr.lib._nvs.read_index(sym)
            # We verify the first two rows in the latest index have the broken behavior from the old version.
            assert len(index_df) == 3
            assert index_df["end_index"].iloc[0] == pd.Timestamp("2025-01-03 00:00:00")
            assert index_df["end_index"].iloc[1] == pd.Timestamp("2025-01-04 00:00:00")
            assert index_df["end_index"].iloc[2] == pd.Timestamp("2025-01-05 23:00:00") + pd.Timedelta(1, unit="ns")

            if use_query_builder:
                q = QueryBuilder().date_range(date_range)
                result = curr.lib.read(sym, query_builder=q, output_format=any_output_format).data
            else:
                result = curr.lib.read(sym, date_range=date_range, output_format=any_output_format).data
            assert_frame_equal_with_arrow(result, expected_df)


@pytest.mark.parametrize(
    "source_index, source_values",
    [
        pytest.param(
            # Source matches rows across all segments including those with broken end_index
            ["2025-01-02 00:02:00", "2025-01-03 00:04:00", "2025-01-05 22:00:00"],
            [10, 11, 12],
            id="update_across_all_segments",
        ),
        pytest.param(
            # Source matches rows only in the two segments with broken end_index
            ["2025-01-02 00:02:00", "2025-01-03 00:04:00"],
            [10, 11],
            id="update_only_broken_segments",
        ),
        pytest.param(
            # Source matches the actual last timestamp of each segment. For segments with broken
            # end_index the actual last value differs from what the key metadata indicates.
            ["2025-01-02 00:02:00", "2025-01-03 00:04:00", "2025-01-05 23:00:00"],
            [10, 11, 12],
            id="update_last_row_of_each_segment",
        ),
        pytest.param(
            # Source timestamps fall in the phantom range between actual segment data end and the
            # broken end_index value. No actual data exists at these timestamps so nothing should match.
            ["2025-01-02 12:00:00", "2025-01-03 12:00:00"],
            [99, 99],
            id="no_match_in_phantom_range",
        ),
        pytest.param(
            # Source at exact broken end_index values (2025-01-03 00:00:00 and 2025-01-04 00:00:00).
            # No actual data exists at these timestamps so nothing should match.
            ["2025-01-03 00:00:00", "2025-01-04 00:00:00"],
            [99, 99],
            id="no_match_at_broken_end_index",
        ),
    ],
)
def test_compat_merge_old_updated_data(pandas_v1_venv, s3_ssl_disabled_storage, lib_name, source_index, source_values):
    # There was a bug where data written using update and old versions of ArcticDB produced data keys where the
    # end_index value was not 1 nanosecond larger than the last index value in the segment (as it should be), but
    # instead contained the start of the date_range passed into the update call.
    # We want to verify merge works correctly with such data.
    arctic_uri = s3_ssl_disabled_storage.arctic_uri
    with CompatLibrary(pandas_v1_venv, arctic_uri, lib_name) as compat:
        sym = "sym"
        df_0 = pd.DataFrame(
            {"col": [0, 0]}, index=[pd.Timestamp("2025-01-02 00:02:00"), pd.Timestamp("2025-01-03 00:01:00")]
        )
        df_1 = pd.DataFrame(
            {"col": [1, 1]}, index=[pd.Timestamp("2025-01-03 00:04:00"), pd.Timestamp("2025-01-04 00:01:00")]
        )
        df_2 = pd.DataFrame(
            {"col": [2, 2]}, index=[pd.Timestamp("2025-01-05 22:00:00"), pd.Timestamp("2025-01-05 23:00:00")]
        )
        # Write to library using old version to produce broken end_index values
        compat.old_lib.write(sym, df_0)
        compat.old_lib.update(sym, df_1, '(pd.Timestamp("2025-01-03 00:00:00"), None)')
        compat.old_lib.update(sym, df_2, '(pd.Timestamp("2025-01-04 00:00:00"), None)')

        with compat.current_version() as curr:
            # Verify the broken index state
            index_df = curr.lib._nvs.read_index(sym)
            assert len(index_df) == 3
            assert index_df["end_index"].iloc[0] == pd.Timestamp("2025-01-03 00:00:00")
            assert index_df["end_index"].iloc[1] == pd.Timestamp("2025-01-04 00:00:00")
            assert index_df["end_index"].iloc[2] == pd.Timestamp("2025-01-05 23:00:00") + pd.Timedelta(1, unit="ns")

            strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)
            source = pd.DataFrame(
                {"col": source_values},
                index=pd.DatetimeIndex([pd.Timestamp(t) for t in source_index]),
            )

            target = curr.lib.read(sym).data
            expected = merge(target, source, strategy)

            curr.lib.merge(sym, source, strategy=strategy)

            result = curr.lib.read(sym).data
            assert_frame_equal(result, expected)


def _stored_index_state(lib, sym):
    """What a symbol's index key says about its index: the descriptor's index type and field count, and the
    normalization metadata's is_physically_stored and RangeIndex step."""
    nvs = lib._nvs
    tsd = nvs.version_store.read_descriptor(sym, nvs._get_version_query(None)).timeseries_descriptor
    descriptor_index = tsd.as_stream_descriptor.index
    norm_index = tsd.normalization.df.common.index
    return (descriptor_index.kind(), descriptor_index.field_count(), norm_index.is_physically_stored, norm_index.step)


def test_compat_append_to_rowless_symbol(pandas_v1_venv, s3_ssl_disabled_storage, lib_name):
    # Which index an empty DataFrame is stored with depends on the client that wrote it, so none of these says anything
    # about the index its user had. Every one has to accept the non-empty frame that user meant to write.
    arctic_uri = s3_ssl_disabled_storage.arctic_uri
    rowrange_df = pd.DataFrame({"col": [1.0]})
    datetime_df = pd.DataFrame({"col": [1.0]}, index=pd.DatetimeIndex([pd.Timestamp("2025-01-01")]))
    with CompatLibrary(pandas_v1_venv, arctic_uri, lib_name) as compat:
        compat.old_lib.execute(
            [
                "lib.write('old_rowrange', pd.DataFrame({'col': []}))",
                "lib.write('old_datetime', pd.DataFrame({'col': []}, index=pd.DatetimeIndex([])))",
            ]
        )
        with compat.current_version() as curr:
            curr.lib.write("new_rowrange", pd.DataFrame({"col": []}))
            curr.lib.write("new_datetime", pd.DataFrame({"col": []}, index=pd.DatetimeIndex([])))

            # Only the old client stored an empty frame's own index.
            assert _stored_index_state(curr.lib, "old_rowrange") == (IndexKind.ROWCOUNT, 0, False, 1)
            assert _stored_index_state(curr.lib, "old_datetime") == (IndexKind.TIMESTAMP, 1, True, 0)
            assert _stored_index_state(curr.lib, "new_rowrange") == (IndexKind.TIMESTAMP, 1, False, 0)
            assert _stored_index_state(curr.lib, "new_datetime") == (IndexKind.TIMESTAMP, 1, False, 0)

            for sym, to_append in [
                ("old_rowrange", rowrange_df),
                ("old_datetime", datetime_df),
                ("new_rowrange", rowrange_df),
                ("new_datetime", datetime_df),
            ]:
                curr.lib.append(sym, to_append)
                assert_frame_equal(curr.lib.read(sym).data, to_append)
                # The appended frame decides the index, so the descriptor and the metadata now agree.
                expected = (
                    (IndexKind.ROWCOUNT, 0, False, 1) if to_append is rowrange_df else (IndexKind.TIMESTAMP, 1, True, 0)
                )
                assert _stored_index_state(curr.lib, sym) == expected, sym


# From 6.18.1 until 7.0.0 write(empty) followed by append(non_empty) can leave is_physically_stored False when it should
# be True. This tests only 6.27.1 (which has the problem) and 5.0.0 (which doesn't have the bug) to save runtime
@pytest.mark.parametrize(
    "old_venv",
    [pytest.param("5.0.0", marks=VENV_COMPAT_TESTS_MARK), pytest.param("6.27.1", marks=VENV_COMPAT_TESTS_MARK)],
    indirect=True,
)
@pytest.mark.parametrize("first_modification", ["append", "update"])
def test_compat_modify_symbol_first_written_empty(old_venv_and_arctic_uri, lib_name, first_modification):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        # Built in the venv, as the CSV round trip of execute() loses the empty DatetimeIndex
        compat.old_lib.execute(
            [
                "lib.write('sym', pd.DataFrame({'col': []}, index=pd.DatetimeIndex([])))",
                f"lib.{first_modification}('sym', pd.DataFrame({{'col': [1.0]}}, index=pd.DatetimeIndex(['2025-01-01'])))",
            ]
        )
        with compat.current_version() as curr:
            # Test the output of get_description is correct
            assert [c.name for c in curr.lib.get_description("sym").columns] == ["col"]

            # Test that reading as arrow and converting to pandas works
            arrow_table = curr.lib.read("sym", output_format=OutputFormat.PYARROW).data
            expected = pd.DataFrame({"col": [1.0]}, index=pd.DatetimeIndex(["2025-01-01"]))
            assert_frame_equal_with_arrow(arrow_table, expected)

            # Test that we can append to the old symbol
            curr.lib.append("sym", pd.DataFrame({"col": [2.0]}, index=pd.DatetimeIndex(["2025-01-02"])))
            expected = pd.DataFrame({"col": [1.0, 2.0]}, index=pd.DatetimeIndex(["2025-01-01", "2025-01-02"]))
            assert_frame_equal(curr.lib.read("sym").data, expected)


# Before 7.0.0 write_pickle pickled Arrow input, and overwriting the symbol now normalizes it
@pytest.mark.parametrize("old_venv", [pytest.param("6.27.1", marks=VENV_COMPAT_TESTS_MARK)], indirect=True)
def test_compat_read_pickled_arrow_then_overwrite(old_venv_and_arctic_uri, lib_name, any_output_format):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    table = pa.table({"col": pa.array([1, 2, 3], pa.int64())})
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        compat.old_lib.execute(
            [
                "import pyarrow as pa",
                "lib.write_pickle('sym', pa.table({'col': pa.array([1, 2, 3], pa.int64())}))",
                "assert lib._nvs.is_symbol_pickled('sym')",
            ]
        )
        with compat.current_version() as curr:
            assert curr.lib._nvs.is_symbol_pickled("sym")
            pickled = curr.lib.read("sym", output_format=any_output_format).data
            assert table.equals(pickled)

            curr.lib.write("sym", pickled)
            assert not curr.lib._nvs.is_symbol_pickled("sym")
            assert table.equals(curr.lib.read("sym", output_format=OutputFormat.PYARROW).data)
            assert_frame_equal(curr.lib.read("sym", output_format=OutputFormat.PANDAS).data, table.to_pandas())


@pytest.mark.skipif(
    _use_pyarrow_strings_in_pandas(),
    reason="merge update does not accept arrow-backed input, which the string column here is under "
    "future.infer_string. Known limitation, same as for arrow input generally.",
)
def test_compat_merge_rowrange_write_new_read_old(old_venv_and_arctic_uri, lib_name):
    old_venv, arctic_uri = old_venv_and_arctic_uri
    sym = "sym"
    strategy = MergeStrategy(MergeAction.UPDATE, MergeAction.DO_NOTHING)

    # 5 rows × 4 columns:
    #   rows_per_segment=2  →  3 row segments  (rows 0–1, 2–3, 4)
    #   columns_per_segment=2  →  2 column slices per row segment  (a/b and c/d)
    # Source updates rows where a=2 (segment 0) and a=4 (segment 1), crossing segment boundaries.
    target = pd.DataFrame(
        {
            "a": np.array([1, 2, 3, 4, 5], dtype=np.int64),
            "b": [1.0, 2.0, 3.0, 4.0, 5.0],
            "c": np.array([10, 20, 30, 40, 50], dtype=np.int64),
            "d": ["x", "y", "z", "w", "v"],
        }
    )
    source = pd.DataFrame(
        {
            "a": np.array([2, 4], dtype=np.int64),
            "b": [200.0, 400.0],
            "c": np.array([2000, 4000], dtype=np.int64),
            "d": ["Y", "W"],
        }
    )
    expected = merge(target, source, strategy, on=["a"])

    with CompatLibrary(old_venv, arctic_uri, lib_name, create_with_current_version=True) as compat:
        with compat.current_version() as curr:
            # Recreate the library with explicit row and column slicing so that the stored data
            # is spread across multiple segments, exercising the full row-range merge code path.
            curr.ac.delete_library(lib_name)
            curr.ac.create_library(
                lib_name,
                library_options=LibraryOptions(rows_per_segment=2, columns_per_segment=2),
            )
            curr.lib = curr.ac.get_library(lib_name)

            curr.lib.write(sym, target)
            curr.lib.merge(sym, source, strategy=strategy, on=["a"])

        if (arctic_uri.startswith("s3") or arctic_uri.startswith("azure")) and "1.6.2" in old_venv.version:
            pytest.skip("Reading the new library on s3 or azure with 1.6.2 requires some work arounds")

        compat.old_lib.assert_read(sym, expected)


def test_compat_storage_lock_write_new_read_old(old_venv_and_arctic_uri, lib_name):
    # The current version gains an optional, old-client-ignored metadata field on the lock segment. An old client
    # reads only the timestamp scalar it always read, so it still sees a metadata-bearing lock as held. This is the
    # "old clients can read new locks" direction.
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        with compat.current_version() as curr:
            with config_context("StorageLock.WaitMs", 50):
                lock = curr.lib._nvs.library_tool().get_storage_lock("compat_lock")
                lock.lock(metadata={"job_name": "blah"})
                # Deliberately left held on disk so the old client observes it. Release the in-memory mutex
                # (without touching the on-disk lock) and drop our reference before leaving the block, so no
                # current-version connection to the library remains open while the old venv runs.
                lock._test_release_local_lock()
                del lock

        compat.old_lib.execute(
            [
                'lock = lib._nvs.version_store.get_storage_lock("compat_lock")',
                'assert lock.try_lock() == False, "old client should see the metadata-bearing lock as held"',
            ]
        )


def test_compat_storage_lock_write_old_read_new(old_venv_and_arctic_uri, lib_name):
    # A lock created by an old client has no metadata field. The current version reads it via read_metadata and
    # list_storage_locks and reports metadata None without error. This is the "new code reads old locks" direction.
    old_venv, arctic_uri = old_venv_and_arctic_uri
    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        compat.old_lib.execute(
            [
                'lock = lib._nvs.version_store.get_storage_lock("compat_lock2")',
                "lock.lock()",
            ]
        )

        with compat.current_version() as curr:
            lib_tool = curr.lib._nvs.library_tool()
            lock = lib_tool.get_storage_lock("compat_lock2")
            assert lock.read_metadata() is None
            locks = {info["name"]: info for info in lib_tool.list_storage_locks()}
            assert "compat_lock2" in locks
            assert locks["compat_lock2"]["metadata"] is None
            del lock
            del lib_tool


def test_norm_meta_column_and_index_names_write_old_read_new(old_venv_and_arctic_uri, lib_name):
    """Can a new venv read column and index names serialized by an old client?"""
    old_venv, arctic_uri = old_venv_and_arctic_uri

    sym = "sym"

    df = pd.DataFrame(
        index=[pd.Timestamp("2018-01-02 00:01:00"), pd.Timestamp("2018-01-02 00:02:00")],
        data={"col_one": ["a", "b"], "col_two": ["c", "d"]},
    )
    df.index.set_names(
        ["col_one"], inplace=True
    )  # specifically testing an odd behaviour when an index name matches a column name

    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        compat.old_lib.execute(
            [
                'df = pd.DataFrame(index=[pd.Timestamp("2018-01-02 00:01:00"), pd.Timestamp("2018-01-02 00:02:00")], data={"col_one": ["a", "b"], "col_two": ["c", "d"]})',
                'df.index.set_names(["col_one"], inplace=True)',
                'lib.write("sym", df)',
            ]
        )

        with compat.current_version() as curr:
            res = curr.lib.get_description(sym)
            assert ["col_one", "col_two"] == [c.name for c in res.columns]
            assert res.index[0][0] == "col_one"
            assert_frame_equal(curr.lib.read(sym).data, df)


def test_norm_meta_column_and_index_names_write_new_read_old(old_venv_and_arctic_uri, lib_name):
    """Can an old venv read column and index names serialized by a new client?"""
    old_venv, arctic_uri = old_venv_and_arctic_uri

    start = pd.Timestamp("2018-01-02")
    index = pd.date_range(start=start, periods=4)

    df = pd.DataFrame(index=index, data={"col_one": [1, 2, 3, 4], "col_two": [1, 2, 3, 4]}, dtype=np.uint64)
    df.index.set_names(
        ["col_one"], inplace=True
    )  # specifically testing an odd behaviour when an index name matches a column name
    # Clients before 6.0.0 describe the column by the name it is stored under.
    if version.Version(old_venv.version) >= version.Version("6.0.0"):
        expected_desc_cols = ["col_one", "col_two"]
    else:
        expected_desc_cols = ["__col_col_one__0", "col_two"]

    with CompatLibrary(old_venv, arctic_uri, lib_name) as compat:
        with compat.current_version() as curr:
            curr.lib.write("sym", df)

        compat.old_lib.execute(
            [
                f"desc = lib.get_description('sym')",
                "actual_desc_cols = [c.name for c in desc.columns]",
                f"assert {expected_desc_cols!r} == actual_desc_cols, f'Actual columns were {{actual_desc_cols}}'",
                "actual_desc_index_name = desc.index[0][0]",
                "assert actual_desc_index_name == 'col_one', f'Actual index name was {actual_desc_index_name}'",
                "actual_df = lib.read('sym').data",
                "assert actual_df.index.name == 'col_one', f'Actual index name was {actual_df.index.name}'",
                "actual_col_names = list(actual_df.columns.values)",
                "assert actual_col_names == ['col_one', 'col_two'], f'Actual col names were {actual_col_names}'",
            ]
        )

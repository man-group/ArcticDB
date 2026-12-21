import pytest

from arcticdb.util.errors import *
import arcticdb.exceptions as ae
from arcticdb.exceptions import *  # keep as wildcard so all_exception_types below includes everything
from arcticdb.exceptions import InternalException, _ArcticLegacyCompatibilityException

test_raise_params = [
    (NormalizationError.E_UNIMPLEMENTED_INPUT_TYPE, NormalizationException),
    (SchemaError.E_UPDATE_NOT_SUPPORTED, SchemaException),
]

specific_exception_types = [
    InternalException,
    NormalizationException,
    MissingDataException,
    SchemaException,
    StorageException,
    UnsortedDataException,
    UserInputException,
]

all_exception_types = [globals()[e] for e in dir(ae) if e.endswith("Exception") or e.endswith("Error")]


@pytest.mark.parametrize("code,exception", test_raise_params)
def test_raise(code, exception):
    with pytest.raises(exception, match=f"E{code.value} a message$"):
        arcticdb_raise(code, lambda: "a message")


@pytest.mark.parametrize("exception_type", all_exception_types)
def test_base_exception(exception_type):
    assert issubclass(exception_type, ArcticException)


def test_base_exception_is_runtimeerror():
    with pytest.raises(RuntimeError):
        raise ArcticException("A bad thing happened")


def test_compat_exception():
    for e in specific_exception_types:
        assert issubclass(e, _ArcticLegacyCompatibilityException)


def test_pickling_error(lmdb_version_store):
    lmdb_version_store.write("sym", [1, 2, 3])
    with pytest.raises(SchemaException):
        lmdb_version_store.append("sym", [4, 5, 6])


def test_internal_error_is_compat_exception(lmdb_version_store):
    lmdb_version_store.write("sym", [1, 2, 3])
    try:
        lmdb_version_store.append("sym", [4, 5, 6])
    except _ArcticLegacyCompatibilityException:
        pass
    except Exception:
        pytest.fail("Should have raised a compat exception")


def test_snapshot_error(lmdb_version_store):
    lmdb_version_store.write("sym", [1, 2, 3])
    lmdb_version_store.snapshot("snap")
    with pytest.raises(InternalException) as e:
        lmdb_version_store.snapshot("snap")


def test_symbol_not_found_exception(lmdb_version_store):
    """Check we match the legacy behaviour where this is not an _ArcticLegacyCompatibilityException"""
    with pytest.raises(NoDataFoundException) as e:
        lmdb_version_store.read("non_existent_symbol")

    assert not issubclass(e.type, _ArcticLegacyCompatibilityException)
    assert issubclass(e.type, ArcticException)


def test_no_such_version_exception(lmdb_version_store):
    """Check we match the legacy behaviour where this is not an _ArcticLegacyCompatibilityException"""
    lmdb_version_store.write("sym", [1, 2, 3])
    with pytest.raises(NoSuchVersionException) as e:
        lmdb_version_store.restore_version("sym", as_of=999)
    assert not issubclass(e.type, _ArcticLegacyCompatibilityException)
    assert issubclass(e.type, NoDataFoundException)
    assert issubclass(e.type, ArcticException)


def test_symbol_list_exception_and_printout(
    s3_store_factory_mock_storage_exception,
    monkeypatch,
    route_env_to_extension,
):  # moto is choosen just because it's easy to give storage error
    # Cap AWS SDK internal retries (default 10 retries, ~25s each across 5 SymbolList backoff attempts = ~130s)
    # before opening the store so S3 ClientConfiguration reads these env vars, while still exercising full
    # SymbolList ExponentialBackoff retry exhaustion.
    monkeypatch.setenv("AWS_RETRY_MODE", "standard")
    monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")
    store = s3_store_factory_mock_storage_exception()
    with pytest.raises(
        InternalException,
        match="Exhausted retry attempts, likely due to errors given by the storage: E_S3_RETRYABLE Retry-able error",
    ):
        store.list_symbols()

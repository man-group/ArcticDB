# Branch work log: fix-delete-data-in-range-date-range-validation

## Reject reversed `date_range` in delete

- A reversed `date_range` passed to `Library.delete_data_in_range` or V1 `NativeVersionStore.delete` raised nothing,
  wrote a new version and deleted every row of the symbol.
- `NativeVersionStore.delete` (`python/arcticdb/version_store/_store.py`) now normalises the range with
  `normalize_dt_range_to_ts` and raises `UserInputException` when the start is after the end, before calling
  `delete_range`. Both APIs go through this path. Equal and open-ended (`None`) bounds remain valid.
- Tests at the end of `python/tests/unit/arcticdb/version_store/test_deletion.py`, parametrised over V1/V2: reversed
  range, range reversed only as UTC instants across timezones (both assert data intact and no new version), and a
  single-point range that must still delete one row.
- `Raises` sections added to `NativeVersionStore.delete` and `Library.delete_data_in_range` docstrings.
- Companion to #3657 (same check for `update`, #1298); independent branch off `master`.

# Branch work log: fix-1298-update-date-range-validation

## Reject reversed `date_range` in `update` (#1298)

- `NativeVersionStore._apply_date_range_to_update_query` (`python/arcticdb/version_store/_store.py`) now raises
  `UserInputException` when the normalised (UTC) start is after the end. Equal bounds and open-ended (`None`)
  bounds remain valid.
- The helper is shared by `update` and `_batch_update_internal`, so V1 `update`, V2 `Library.update` and
  `Library.update_batch` are all covered. Batch update raises before anything is written.
- Previously a reversed range filtered the input to nothing and wrote a new version (or created an empty symbol with
  `upsert=True`).
- Tests in `TestUpdateWithDateRange` (`python/tests/unit/arcticdb/version_store/test_update.py`), parametrised over
  batch/non-batch: reversed range, reversed range with `upsert` on a missing symbol, ranges reversed only as UTC
  instants across timezones, and a single-point range that must still succeed.
- `test_arrow_writes.py`: removed the `start_gt_end` case from `DATE_RANGE_BOUNDS`; it only checked Arrow/pandas
  parity for the old silent behaviour. Replaced by `test_update_with_reversed_date_range_raises` (PyArrow/Polars input,
  naive and tz-aware), asserting `UserInputException` and that no version is written.
- `Raises` sections added to the `update` / `update_batch` docstrings.
- Possible follow-up: `delete(date_range=...)` has no ordering check either.

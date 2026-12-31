# Branch work log: fix-1996-aggregation-column-order

## Output columns follow the `agg` dict order (#1996)

- Root cause: the `set_aggregations` binding on the resample clauses and the `AggregationClause` constructor
  (`cpp/arcticdb/version/python_bindings.cpp`) converted the Python `agg` dict to a `std::unordered_map`, losing
  insertion order. `named_aggregators_from_dict` (`cpp/arcticdb/python/python_utils.hpp`) then built the aggregators,
  and so the output columns, in hash order, which also differs between standard libraries/platforms.
- Fix: both bindings take a `py::dict` and `named_aggregators_from_dict` iterates it in insertion order. Python API
  unchanged. Affects resample and groupby.
- Tests: `test_resampling_output_column_order_matches_aggregation_dict` (`test_resample.py`) and
  `test_groupby_output_column_order_matches_aggregation_dict` plus a pickled-QueryBuilder variant
  (`test_aggregation.py`), forward and reversed dict order, pandas and Arrow output.
- Docstrings of `QueryBuilder.groupby` / `QueryBuilder.resample` state the column order.
- Follow-up idea: `generic_aggregation_test` / `generic_resample_test` (`python/arcticdb/util/test.py`) sort columns
  before comparing, which hid this bug; they could compare order directly now.

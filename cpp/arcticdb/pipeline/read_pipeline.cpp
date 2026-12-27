#include <arcticdb/entity/types.hpp>
#include <arcticdb/entity/performance_tracing.hpp>
#include <arcticdb/pipeline/read_pipeline.hpp>
#include <arcticdb/processing/clause.hpp>
#include <arcticdb/processing/clause_info.hpp>
#include <arcticdb/stream/stream_utils.hpp>
#include <arcticdb/util/lossless_cast.hpp>
#include <arcticdb/util/simple_string_hash.hpp>

#include <folly/container/F14Set.h>

#include <algorithm>

namespace {

using namespace arcticdb;
using namespace arcticdb::pipelines;

util::BitSet build_column_bitset(const StreamDescriptor& desc, const folly::F14FastSet<std::string_view>& columns) {
    util::BitSet col_bitset(static_cast<util::BitSetSizeType>(desc.fields().size()));
    for (std::size_t c = 0; c < static_cast<std::size_t>(desc.fields().size()); ++c) {
        auto& f = desc.fields(static_cast<int>(c));
        col_bitset[c] = c < desc.index().field_count() || columns.find(f.name()) != columns.end();
    }

    ARCTICDB_DEBUG(log::version(), "{} columns set", col_bitset.count());
    return col_bitset;
}

util::BitSet build_column_bitset(const StreamDescriptor& desc, const std::vector<std::string>& columns) {
    folly::F14FastSet<std::string_view> col_set{columns.begin(), columns.end()};
    return build_column_bitset(desc, col_set);
}

std::optional<util::BitSet> clause_column_bitset(
        const StreamDescriptor& desc, const std::vector<std::shared_ptr<Clause>>& clauses
) {
    folly::F14FastSet<std::string_view> column_set;
    for (const auto& clause : clauses) {
        for (const auto& column : clause->clause_info().input_columns_) {
            column_set.insert(std::string_view(column));
        }
    }
    if (!column_set.empty())
        return build_column_bitset(desc, column_set);
    else
        return std::nullopt;
}

template<class C>
void foreach_active_bit(const util::BitSet& bs, C&& visitor) {
    C&& op = std::forward<C>(visitor);
    for (auto r = bs.first(); r != bs.end(); ++r) {
        op(*r);
    }
}

bool contains_index_column(const std::vector<std::string>& columns, const StreamDescriptor& desc) {
    return desc.index().field_count() == 0 || std::ranges::find(columns, desc.fields(0).name()) != std::end(columns);
}

auto add_index_column(const std::vector<std::string>& columns, const StreamDescriptor& desc) {
    std::vector<std::string> columns_with_index{columns};
    columns_with_index.emplace_back(desc.fields(0).name());
    return columns_with_index;
}

// Returns std::nullopt if all columns are required, which is the case if requested_columns is std::nullopt
// Otherwise augment the requested_columns bitset with columns that are required by any of the clauses
std::optional<util::BitSet> overall_column_bitset(
        const StreamDescriptor& desc, const std::vector<std::shared_ptr<Clause>>& clauses,
        const std::optional<util::BitSet>& requested_columns
) {
    // std::all_of returns true if the range is empty
    auto clauses_can_combine_with_column_selection =
            std::ranges::all_of(clauses, [](const std::shared_ptr<Clause>& clause) {
                return clause->clause_info().can_combine_with_column_selection_;
            });
    user_input::check<ErrorCode::E_INVALID_USER_ARGUMENT>(
            !requested_columns.has_value() || clauses_can_combine_with_column_selection,
            "Cannot combine provided clauses with column selection"
    );

    if (clauses_can_combine_with_column_selection) {
        if (requested_columns.has_value()) {
            auto clause_bitset = clause_column_bitset(desc, clauses);
            return clause_bitset.has_value() ? *requested_columns | *clause_bitset : requested_columns;
        } else {
            return std::nullopt;
        }
    } else {
        // clauses_can_combine_with_column_selection is false implies requested_columns.has_value() is false by the
        // previous check
        return clause_column_bitset(desc, clauses);
    }
}

FilterQuery create_static_col_filter(std::shared_ptr<PipelineContext> pipeline_context) {
    return [pipeline = std::move(pipeline_context
            )](const index::IndexSegmentReader& isr, std::unique_ptr<util::BitSet>&& input) mutable {
        auto res = std::make_unique<util::BitSet>(static_cast<util::BitSetSizeType>(isr.size()));
        auto start_col = isr.column(index::Fields::start_col).begin<stream::SliceTypeDescriptorTag>();
        auto end_col = isr.column(index::Fields::end_col).begin<stream::SliceTypeDescriptorTag>();
        const bool only_index_selected = pipeline->only_index_columns_selected();
        if (input) {
            bm::bvector<>::enumerator en = input->first();
            bm::bvector<>::enumerator en_end = input->end();
            size_t pos{0};

            while (en < en_end) {
                const auto dist = *en - pos;
                pos = *en;
                std::advance(start_col, dist);
                std::advance(end_col, dist);
                (*res)[*en] =
                        only_index_selected || pipeline->overall_column_bitset_->any_range(*start_col, *end_col - 1);
                ++en;
            }

        } else {
            for (std::size_t r = 0, end = isr.size(); r < end; ++r) {
                (*res)[r] = pipeline->overall_column_bitset_->any_range(*start_col, *end_col - 1);
                ++start_col;
                ++end_col;
            }
        }
        ARCTICDB_DEBUG(log::version(), "Column filter has {} bits set", res->count());
        return res;
    };
}

FilterQuery create_dynamic_col_filter(std::shared_ptr<PipelineContext> pipeline_context) {
    return [pipeline = std::move(pipeline_context
            )](const index::IndexSegmentReader& isr, std::unique_ptr<util::BitSet>&& input) mutable {
        auto res = std::make_unique<util::BitSet>(
                static_cast<util::BitSetSizeType>(pipeline->overall_column_bitset_->size())
        );
        util::check(isr.bucketize_dynamic(), "Expected column group in index segment reader dynamic column filter");
        auto hash_bucket = isr.column(index::Fields::hash_bucket).begin<stream::SliceTypeDescriptorTag>();
        auto num_buckets = isr.column(index::Fields::num_buckets).begin<stream::SliceTypeDescriptorTag>();

        bm::bvector<>::enumerator col = pipeline->overall_column_bitset_->first();
        bm::bvector<>::enumerator col_end = pipeline->overall_column_bitset_->end();
        std::unordered_set<size_t> cols_hashes;
        while (col < col_end) {
            // we use raw_hashes for each col
            // A FrameSlice stores (hash_bucket, total_buckets) at the time of writing that slice
            // so a column will exist inside a slice iff col_hash % total_buckets == hash_bucket
            cols_hashes.insert(bucketize(pipeline->on_disk_descriptor().field(*col).name(), std::nullopt));
            ++col;
        }

        if (input) {
            bm::bvector<>::enumerator en = input->first();
            bm::bvector<>::enumerator en_end = input->end();
            size_t pos{0};

            while (en < en_end) {
                const auto dist = *en - pos;
                pos = *en;
                std::advance(hash_bucket, dist);
                std::advance(num_buckets, dist);
                (*res)[*en] = std::ranges::find_if(cols_hashes, [&num_buckets, &hash_bucket](auto col_hash) {
                                  return (col_hash % *num_buckets) == (*hash_bucket);
                              }) != cols_hashes.end();
                ++en;
            }

        } else {
            for (std::size_t r = 0, end = isr.size(); r < end; ++r) {
                (*res)[r] = std::ranges::find_if(cols_hashes, [&num_buckets, &hash_bucket](auto col_hash) {
                                return (col_hash % *num_buckets) == (*hash_bucket);
                            }) != cols_hashes.end();
                ++hash_bucket;
                ++num_buckets;
            }
        }
        ARCTICDB_DEBUG(log::version(), "Dynamic column filter has {} bits set", res->count());
        return res;
    };
}

FilterQuery create_row_filter(RowRange&& range) {
    return [rg = std::move(range
            )](const index::IndexSegmentReader& container, std::unique_ptr<util::BitSet>&& input) mutable {
        auto res = std::make_unique<util::BitSet>(static_cast<util::BitSetSizeType>(container.size()));
        for (std::size_t r = 0, end = container.size(); r < end; ++r) {
            bool included = is_slice_in_row_range(slice_row_range_at(container, r), rg);
            ARCTICDB_DEBUG(log::version(), "Row {} is {} range {}", r, included ? "inside" : "outside", rg);
            (*res)[r] = included;
        }

        if (input)
            *res &= *input;

        ARCTICDB_DEBUG(log::version(), "Row filter has {} bits set", res->count());
        return res;
    };
}

FilterQuery create_index_filter(
        const IndexRange& range, bool dynamic_schema, bool column_groups, bool is_read_operation
) {
    return [rg = range, dynamic_schema, column_groups, is_read_operation](
                   const index::IndexSegmentReader& container, std::unique_ptr<util::BitSet>&& input
           ) mutable {
        auto maybe_index_type =
                container.seg().scalar_at<uint8_t>(0u, util::lossless_cast<size_t>(index::Fields::index_type));
        const auto index_type = IndexDescriptor::Type(maybe_index_type.value());
        switch (index_type) {
        case IndexDescriptorImpl::Type::TIMESTAMP: {
            return build_bitset_for_index<index::IndexSegmentReader, stream::TimeseriesIndex>(
                    container, rg, dynamic_schema, column_groups, is_read_operation, std::move(input)
            );
        }
        case IndexDescriptorImpl::Type::STRING: {
            return build_bitset_for_index<index::IndexSegmentReader, stream::TableIndex>(
                    container, rg, dynamic_schema, column_groups, is_read_operation, std::move(input)
            );
        }
        default:
            util::raise_rte("Unknown index type {} in create_index_filter", uint32_t(index_type));
        }
    };
}

void build_col_read_query_filters(
        std::shared_ptr<PipelineContext> pipeline_context, bool dynamic_schema, bool column_groups,
        std::vector<FilterQuery>& queries
) {
    if (pipeline_context->only_index_columns_selected() && pipeline_context->overall_column_bitset_->count() > 0) {
        auto query = [pipeline = std::move(pipeline_context
                      )](const index::IndexSegmentReader& isr, std::unique_ptr<util::BitSet>&& input) mutable {
            auto res = std::make_unique<util::BitSet>(static_cast<util::BitSetSizeType>(isr.size()));
            auto start_row = isr.column(index::Fields::start_row).begin<stream::SliceTypeDescriptorTag>();
            auto start_row_end = isr.column(index::Fields::start_row).end<stream::SliceTypeDescriptorTag>();
            size_t index_segment_row = 0;
            ankerl::unordered_dense::set<decltype(start_row)::value_type> requested_start_rows;
            while (start_row != start_row_end) {
                auto [it, inserted] = requested_start_rows.insert(*start_row);
                if (inserted) {
                    res->set_bit(index_segment_row, true);
                    requested_start_rows.insert(*start_row);
                }
                ++index_segment_row;
                ++start_row;
            }
            if (input) {
                res->combine_operation_and(*input, bm::bvector<>::opt_none);
            }
            return res;
        };
        queries.push_back(std::move(query));
    } else if (pipeline_context->overall_column_bitset_) {
        if (column_groups)
            queries.emplace_back(create_dynamic_col_filter(std::move(pipeline_context)));
        else if (!dynamic_schema)
            queries.emplace_back(create_static_col_filter(std::move(pipeline_context)));
    }
}

std::vector<FilterQuery> build_read_query_filters(
        const std::shared_ptr<PipelineContext>& pipeline_context, const ReadQuery& query, bool dynamic_schema,
        bool column_groups
) {
    using namespace arcticdb::pipelines;
    std::vector<FilterQuery> queries;

    build_row_read_query_filters(query, dynamic_schema, column_groups, queries);
    build_col_read_query_filters(pipeline_context, dynamic_schema, column_groups, queries);

    return queries;
}

} // namespace

namespace arcticdb::pipelines {

void build_row_read_query_filters(
        const ReadQuery& query, bool dynamic_schema, bool column_groups, std::vector<FilterQuery>& queries
) {
    if (query.index_range.has_value()) {
        if (query.index_range->specified_) {
            queries.emplace_back(create_index_filter(*query.index_range, dynamic_schema, column_groups, true));
        }
    }
    util::variant_match(
            query.row_range,
            [&](const RowRange& row_range) {
                queries.emplace_back(create_row_filter(RowRange{row_range.first, row_range.second}));
            },
            [](const auto&) {}
    );
}

std::vector<FilterQuery> build_update_query_filters(
        const std::optional<IndexRange>& range, const stream::Index& index, const IndexRange& index_range,
        bool dynamic_schema, bool column_groups
) {
    // If a range was supplied, construct a query based on the type of the supplied range, otherwise create a query
    // based on the index type of the incoming update frame. All three types must match, i.e. the index type of the
    // frame to be appended to, the type of the frame being appended, and the specified range, if supplied.
    std::vector<FilterQuery> queries;
    if (range.has_value()) {
        util::check(
                std::holds_alternative<stream::TimeseriesIndex>(index),
                "Cannot partition by time when a rowcount-indexed frame was supplied"
        );
        queries.emplace_back(create_index_filter(*range, dynamic_schema, column_groups, false));
    } else {
        util::variant_match(
                index,
                [&](const stream::TimeseriesIndex&) {
                    queries.emplace_back(
                            create_index_filter(IndexRange{index_range}, dynamic_schema, column_groups, false)
                    );
                },
                [&](const IndexRange& index_range) {
                    util::check(
                            std::holds_alternative<stream::TimeseriesIndex>(index),
                            "Cannot partition by time when a rowcount-indexed frame was supplied"
                    );
                    queries.emplace_back(
                            create_index_filter(IndexRange{index_range}, dynamic_schema, column_groups, false)
                    );
                },
                [&](const auto&) {
                    util::variant_match(
                            index,
                            [&](const stream::TimeseriesIndex&) {
                                queries.emplace_back(create_index_filter(
                                        IndexRange{index_range}, dynamic_schema, column_groups, false
                                ));
                            },
                            [&](const stream::RowCountIndex&) {
                                RowRange row_range{
                                        std::get<NumericId>(index_range.start_),
                                        std::get<NumericIndex>(index_range.end_)
                                };
                                queries.emplace_back(create_row_filter(std::move(row_range)));
                            },
                            [&](const auto&) {}
                    );
                }
        );
    }
    return queries;
}

std::optional<CombinedQuery> combine_filter_functions(std::vector<FilterQuery>& filters) {
    if (filters.empty())
        return std::nullopt;

    return [&](const index::IndexSegmentReader& container) mutable {
        auto filter = filters.begin();
        auto bitset = (*filter)(container, std::unique_ptr<util::BitSet>{});
        for (++filter; filter != filters.end(); ++filter) {
            bitset = (*filter)(container, std::move(bitset));
        }
        return bitset;
    };
}

std::vector<SliceAndKey> filter_index(
        const index::IndexSegmentReader& index_segment_reader, std::optional<CombinedQuery>&& query
) {
    ARCTICDB_SAMPLE_DEFAULT(FilterIndex)
    std::vector<SliceAndKey> output{};
    if (!index_segment_reader.empty()) {
        if (query) {
            auto row_bitset = (*query)(index_segment_reader);
            ARCTICDB_DEBUG(log::version(), "Row bitset has {} bits set of {}", row_bitset->count(), row_bitset->size());
            output.reserve(row_bitset->count());
            foreach_active_bit(*row_bitset, [&](auto r) { output.emplace_back(index_segment_reader.row(r)); });
        } else {
            output.reserve(index_segment_reader.size());
            for (auto i = 0u; i < index_segment_reader.size(); ++i) {
                output.emplace_back(index_segment_reader.row(i));
            }
        }
    }
    ARCTICDB_DEBUG(log::version(), "Returning filtered output with {} data keys", output.size());
    return output;
}

std::optional<util::BitSet> requested_column_bitset_including_index(
        const StreamDescriptor& desc, const std::optional<std::vector<std::string>>& columns
) {
    // Add the index column if it's not there
    if (columns.has_value()) {
        if (!contains_index_column(*columns, desc)) {
            ARCTICDB_DEBUG(log::version(), "Specified columns missing index column");
            return build_column_bitset(desc, add_index_column(*columns, desc));
        } else {
            return build_column_bitset(desc, *columns);
        }
    }
    return std::nullopt;
}

void get_column_bitset_in_context(const ReadQuery& query, const std::shared_ptr<PipelineContext>& pipeline_context) {
    pipeline_context->set_selected_columns(query.columns);
    pipeline_context->overall_column_bitset_ = overall_column_bitset(
            pipeline_context->on_disk_descriptor(), query.clauses_, pipeline_context->selected_columns_
    );
}

std::vector<FilterQuery> get_column_bitset_and_query_functions(
        const ReadQuery& query, const std::shared_ptr<PipelineContext>& pipeline_context, bool dynamic_schema,
        bool column_groups
) {
    using namespace arcticdb::pipelines::index;
    get_column_bitset_in_context(query, pipeline_context);
    return build_read_query_filters(pipeline_context, query, dynamic_schema, column_groups);
}

} // namespace arcticdb::pipelines

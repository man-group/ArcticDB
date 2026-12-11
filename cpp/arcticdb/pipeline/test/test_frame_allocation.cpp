#include <gtest/gtest.h>

#include <arcticdb/pipeline/read_frame.hpp>
#include <arcticdb/pipeline/pipeline_context.hpp>
#include <arcticdb/stream/index.hpp>

TEST(OutputFrame, AllocateChunked) {
    using namespace arcticdb;
    using namespace arcticdb::pipelines;

    auto context = std::make_shared<PipelineContext>();
    FrameSlice slice1{{1, 45}, {0, 400}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice1, AtomKey{}});
    FrameSlice slice2{{46, 70}, {0, 400}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice2, AtomKey{}});
    FrameSlice slice3{{1, 45}, {400, 500}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice3, AtomKey{}});
    FrameSlice slice4{{46, 70}, {400, 500}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice4, AtomKey{}});
    FrameSlice slice5{{1, 45}, {500, 720}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice5, AtomKey{}});
    FrameSlice slice6{{46, 70}, {500, 720}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice6, AtomKey{}});

    for (auto i = 0; i < 6; ++i) {
        if (!(i & 1))
            context->fetch_index_.set_bit(i);
    }

    auto index = stream::TimeseriesIndex::default_index();
    auto desc = index.create_stream_descriptor(
            NumericId{123},
            {
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_1"),
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_2"),
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_3"),
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_4"),
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_5"),
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_6"),
            }
    );

    context->set_on_disk_descriptor(std::move(desc));
    auto read_options = ReadOptions{};
    read_options.set_output_config(ArrowOutputConfig{.default_string_format_ = ArrowOutputStringFormat::LARGE_STRING});
    auto frame = allocate_frame(context, read_options);
    ASSERT_EQ(frame.row_count(), 720);
}

TEST(OutputFrame, AllocateContiguousNumpy) {
    using namespace arcticdb;
    using namespace arcticdb::pipelines;

    auto context = std::make_shared<PipelineContext>();
    FrameSlice slice1{{1, 45}, {0, 10}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice1, AtomKey{}});
    FrameSlice slice2{{1, 45}, {10, 30}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice2, AtomKey{}});
    FrameSlice slice3{{1, 45}, {30, 60}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice3, AtomKey{}});
    context->fetch_index_.set_bit(0);
    context->fetch_index_.set_bit(1);
    context->fetch_index_.set_bit(2);

    auto index = stream::TimeseriesIndex::default_index();
    auto desc = index.create_stream_descriptor(
            NumericId{123},
            {
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_1"),
                    scalar_field(DataType::FLOAT64, "col_2"),
            }
    );

    context->set_on_disk_descriptor(desc);
    auto read_options = ReadOptions{};
    read_options.set_output_config(PandasOutputConfig{});
    auto frame = allocate_frame(context, read_options);
    ASSERT_EQ(frame.row_count(), 60);
    for (auto& column : frame.columns()) {
        ASSERT_EQ(column->num_blocks(), 1);
    }
}

TEST(OutputFrame, AllocateMixedNumpyArrow) {
    using namespace arcticdb;
    using namespace arcticdb::pipelines;

    auto context = std::make_shared<PipelineContext>();
    FrameSlice slice1{{1, 45}, {0, 10}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice1, AtomKey{}});
    FrameSlice slice2{{1, 45}, {10, 30}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice2, AtomKey{}});
    FrameSlice slice3{{1, 45}, {30, 60}};
    context->slice_and_keys_.emplace_back(SliceAndKey{slice3, AtomKey{}});
    context->fetch_index_.set_bit(0);
    context->fetch_index_.set_bit(1);
    context->fetch_index_.set_bit(2);

    auto index = stream::TimeseriesIndex::default_index();
    auto desc = index.create_stream_descriptor(
            NumericId{123},
            {
                    scalar_field(DataType::ASCII_DYNAMIC64, "col_1"),
                    scalar_field(DataType::FLOAT64, "col_2"),
            }
    );

    context->set_on_disk_descriptor(desc);
    auto read_options = ReadOptions{};
    read_options.set_output_config(PandasOutputConfig{PandasStringFormat::ARROW_LARGE_STRING});
    auto frame = allocate_frame(context, read_options);
    ASSERT_EQ(frame.row_count(), 60);
    ASSERT_EQ(frame.column(0u).num_blocks(), 1);
    ASSERT_EQ(frame.column(1u).num_blocks(), 3);
    ASSERT_EQ(frame.column(2u).num_blocks(), 1);
}

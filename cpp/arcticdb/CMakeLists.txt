option(TEST "Build all tests." ON)
option(BUILD_WITH_REMOTERY "Build ArcticDB with Remotery (used for performance analysis)" OFF)
option(SSL_LINK "Link against SSL libraries." ON)
set(_hide_linked_symbols_default ON)
if(ARCTICDB_DEV_SHARED_LIBS)
    set(_hide_linked_symbols_default OFF)
endif()
option(HIDE_LINKED_SYMBOLS "Passed `exclude-libs` through to linker, ensuring linked library symbols are not exported. Shrinks binary size." ${_hide_linked_symbols_default})
set(_thin_archives_default OFF)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND DEFINED ENV{ARCTICDB_THIN_ARCHIVES} AND NOT "$ENV{ARCTICDB_THIN_ARCHIVES}" STREQUAL "" AND "$ENV{ARCTICDB_THIN_ARCHIVES}")
    set(_thin_archives_default ON)
endif()
option(ARCTICDB_THIN_ARCHIVES "Use thin archives for intermediate static libraries. Faster incremental builds but archives are not self-contained — do not use if distributing link-time intermediate results like arcticdb_core_static.a." ${_thin_archives_default})

find_package(GTest CONFIG REQUIRED)
include(CTest)
include(GoogleTest)

include(GenerateExportHeader)
# System and third-party libraries with built-in find_package Config
cmake_policy(PUSH)
    if (EXISTS "/usr/local/lib64/aws-c-cal/cmake/modules/FindLibCrypto.cmake") # Workaround old AWS SDK bug
        cmake_policy(SET CMP0045 OLD)
    endif()
    find_package(AWSSDK REQUIRED COMPONENTS s3 identity-management)
cmake_policy(POP)

find_package(Boost REQUIRED)
find_package(fmt REQUIRED)
find_package(sparrow CONFIG REQUIRED)
find_package(spdlog REQUIRED)
find_package(Folly REQUIRED)
find_package(Gflags REQUIRED)
find_package(LZ4 REQUIRED)
find_package(prometheus-cpp CONFIG REQUIRED)
find_package(Threads REQUIRED)
find_package(double-conversion REQUIRED)
find_package(unordered_dense CONFIG REQUIRED)

if(NOT WIN32 AND ${SSL_LINK})
    find_package(Kerberos REQUIRED)
endif()

# Required to allow protobuf to use the correct version of absl:
# https://github.com/protocolbuffers/protobuf/issues/12292#issuecomment-1529680040
find_package(protobuf REQUIRED CONFIG)
find_package(mongocxx REQUIRED)
find_package(bsoncxx REQUIRED)
find_package(xxHash REQUIRED)
find_package(zstd CONFIG REQUIRED)  # "CONFIG" bypasses our cpp/CMake/FindZstd.cmake module

find_package(azure-identity-cpp CONFIG REQUIRED)
find_package(azure-storage-blobs-cpp CONFIG REQUIRED)
find_package(PCRE2 REQUIRED COMPONENTS 8BIT 32BIT)

if(ARCTICDB_MIMALLOC_ENABLED)
    if(NOT ARCTICDB_USING_CONDA)
        find_package(mimalloc CONFIG REQUIRED)
    endif()
    set(ARCTICDB_MIMALLOC_TARGET $<IF:$<TARGET_EXISTS:mimalloc-static>,mimalloc-static,mimalloc>)
endif()

if(${ARCTICDB_ENABLE_PERFORMANCE_SAMPLING})
    find_package(unofficial-perfetto CONFIG REQUIRED)
endif()

if(${BUILD_WITH_REMOTERY})
    add_compile_definitions(USE_REMOTERY)
endif()

# conda-forge builds against an old macOS SDK whose libc++ availability annotations would
# otherwise forbid newer C++ features; conda ships its own libc++ runtime that provides the
# symbols, so disabling the annotations is safe there.
# See: https://conda-forge.org/docs/maintainer/knowledge_base.html#newer-c-features-with-old-sdk
#
# Do NOT define this for the vcpkg/PyPI wheel: it links the *system* libc++, and disabling
# availability makes libc++ assume every feature is present and emit *strong* references to
# symbols that only exist in newer system dylibs (e.g. std::__hash_memory, gated on the
# macOS 26 / LLVM 21 SDK). The wheel then links fine on the build runner but fails to dlopen
# on older macOS with "Symbol not found: __ZNSt3__113__hash_memoryEPKvm". Leaving the
# annotations enabled lets libc++ back-deploy correctly for the deployment target.
if(${ARCTICDB_USING_CONDA})
    if(APPLE)
        if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang" OR CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
            add_compile_definitions(_LIBCPP_DISABLE_AVAILABILITY)
        endif()
    endif()
endif()

if(NOT ${ARCTICDB_USING_CONDA})
    find_package(Libevent CONFIG REQUIRED)
    set(ARCTICDB_MONGO_LIBS $<IF:$<TARGET_EXISTS:mongo::mongocxx_static>,mongo::mongocxx_static,mongo::mongocxx_shared>)
    set(Zstd_LIBRARY $<IF:$<TARGET_EXISTS:zstd::libzstd_shared>,zstd::libzstd_shared,zstd::libzstd_static>)
else()

    # ARCTICDB_USING_CONDA is used in header of the files including vendored
    # sources to be able to use dependencies via conda at compile time.
    # TODO: rely on CMake directives instead of `ARCTICDB_USING_CONDA`.
    add_compile_definitions(ARCTICDB_USING_CONDA)

    SET(HIDE_LINKED_SYMBOLS OFF)

    find_package(pybind11 REQUIRED)
    find_package(Libevent  REQUIRED)
    find_package(semimap REQUIRED)

    find_package(recycle REQUIRED)
    find_package(msgpack-c REQUIRED)

    find_package(EnTT REQUIRED)

    if(${BUILD_WITH_REMOTERY})
        find_package(Remotery REQUIRED)
    endif()

    set(ARCTICDB_MONGO_LIBS mongo::mongocxx_shared mongo::bsoncxx_shared)

    set(Zstd_LIBRARY zstd::libzstd_shared)

endif()

if(${ARCTICDB_USING_CONDA} OR CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    # Adapt Folly::folly_deps to remove an non-existent include directory
    # (which is supposedly only present on Linux and used for the static build of Folly)
    get_target_property(NEW_FOLLY_DEPS Folly::folly_deps INTERFACE_INCLUDE_DIRECTORIES)
    set(NON_EXISTENT_INCLUDE_DIR "/usr/local/opt/openssl/include")
    message(STATUS "Folly's INTERFACE_INCLUDE_DIRECTORIES to remove: ${NON_EXISTENT_INCLUDE_DIR}")
    list(REMOVE_ITEM NEW_FOLLY_DEPS "${NON_EXISTENT_INCLUDE_DIR}")
    set_target_properties(Folly::folly_deps PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "${NEW_FOLLY_DEPS}")
endif()

# Have to statically link xxhash as inlining causes non-deterministic hashing, and cannot dynamically link
# # since `XXH_state_t` which we rely on is only available when statically linking.
add_library(xxHash STATIC IMPORTED)
set_target_properties(xxHash PROPERTIES IMPORTED_LOCATION ${xxHash_LIBRARY})
set_target_properties(xxHash PROPERTIES INTERFACE_INCLUDE_DIRECTORIES ${xxHash_INCLUDE_DIR})

if (NOT WIN32)
    find_library(Sasl2_LIBRARY NAMES sasl2 libsasl2 PATHS /usr/local/lib/libsasl2.a REQUIRED)
endif ()


find_path(BITMAGIC_INCLUDE_DIRS "bitmagic/bm.h")

set(FIND_LIBRARY_USE_LIB64_PATHS ON)

################################################################################
##            Interlibrary dependencies
################################################################################
##  OBJECT libraries & usage INTERFACE targets:
##    arcticdb_core_object       (pure C++ .o)  <-- arcticdb_core_usage
##    arcticdb_python_common     (Python .o)    <-- arcticdb_python_common_usage
##    arcticdb_python            (pybind11 .o)  --> arcticdb_ext
##
##  Static archives (kept for external consumers, e.g. arcticdb-enterprise):
##    arcticdb_core_cpp_static = arcticdb_core_object + arcticdb_core_usage
##    arcticdb_core_static     = arcticdb_core_object + arcticdb_python_common
##                               + arcticdb_python_common_usage
##
##  Local-dev shared libraries (opt-in: ARCTICDB_DEV_SHARED_LIBS=ON):
##    arcticdb_core_dev          = arcticdb_core_object + WHOLE_ARCHIVE(proto)
##                                 + PRIVATE static deps + COMPILE_ONLY usage
##    arcticdb_python_common_dev = arcticdb_python_common + arcticdb_core_dev
##
##  Final targets link direct OBJECTs by default, or *_dev when DEV_SHARED_LIBS:
##    arcticdb_ext               <- core + python_common + arcticdb_python
##    test_unit_arcticdb         <- core + python_common + test_helpers (+ test_obj_*)
##    test_<module> (optional)   <- core (+ python_common for arrow/version/python)
##    benchmarks / rapidcheck    <- core
################################################################################
set(TEST_DISCOVERY_TIMEOUT, 60)

IF("${CMAKE_BUILD_TYPE}" STREQUAL "Debug" AND NOT DEFINED ENV{DEBUG_BUILD})
    set(ENV{DEBUG_BUILD} TRUE)
ENDIF()

IF($ENV{DEBUG_BUILD})
    # Add macros definition here
    message("Setting debug flags")
    ADD_DEFINITIONS(-DDEBUG_BUILD)
ELSE()
    message(STATUS "Not setting debug flags")
ENDIF()

IF(DEFINED ENV{USE_SLAB_ALLOCATOR})
    message(STATUS "Setting USE_SLAB_ALLOCATOR")
    ADD_DEFINITIONS(-DUSE_SLAB_ALLOCATOR)
ENDIF()

set(CMAKE_INSTALL_RPATH "\\$ORIGIN/lib")

# conda-forge's compiler activation puts -Wl,-rpath,$PREFIX/lib in LDFLAGS; building in-tree does not go
# through it, so arcticdb_ext and the test binaries would resolve libstdc++, libssl and libcrypto through the
# system paths rather than the environment they were compiled against. Skipped under conda-build, which has the
# activation and where CONDA_PREFIX is the build-tools prefix - relocation only rewrites RPATHs inside $PREFIX,
# so that path would ship as a dangling absolute RPATH.
if(ARCTICDB_USING_CONDA AND CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT DEFINED ENV{CONDA_BUILD})
    if(NOT DEFINED ENV{CONDA_PREFIX})
        message(FATAL_ERROR "ARCTICDB_USING_CONDA is set but no conda environment is active. Activate the "
                "environment before configuring, or the built objects will load the host's libstdc++ and "
                "OpenSSL and fail at import with missing GLIBCXX/OPENSSL symbol versions.")
    endif()
    list(APPEND CMAKE_BUILD_RPATH "$ENV{CONDA_PREFIX}/lib")
    list(APPEND CMAKE_INSTALL_RPATH "$ENV{CONDA_PREFIX}/lib")
endif()

if (NOT MSVC)
    if(NOT ${ARCTICDB_USING_CONDA})
        # Compilers on conda-forge are relatively strict.
        # For now, we do not want to treat warnings as errors for those builds.
        add_compile_options("-Werror")
    endif()
    add_compile_options("${ARCTICDB_DEBUG_INFO_FLAG}")
    if (NOT ARCTICDB_DEV_SHARED_LIBS AND (NOT ${ARCTICDB_USING_CONDA} OR NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin"))
        add_compile_options("-fvisibility=hidden")
    endif()
    add_compile_options("-fno-omit-frame-pointer")
else()
    add_compile_options(
        /wd4250 # Suppress inherits via dominance warning
        /we4100 # Unused function parameter is an error
    )
    if(NOT ${ARCTICDB_USING_CONDA})
        # Some of the warnings are due to the protobuf library,
        # observed for the conda-forge builds.
        # For now, we do not want to treat warnings as errors for those builds.
        # See: https://github.com/protocolbuffers/protobuf/pull/20840
        add_compile_options(
            /WX
            /we4189 # Unused local variable is an error
        )
    endif()
endif ()

## Core library without python bindings ##
set(arcticdb_srcs
        storage/memory_layout.hpp
        # header files
        arrow/arrow_handlers.hpp
        arrow/arrow_c_interface.hpp
        arrow/arrow_schema_utils.hpp
        arrow/arrow_utils.hpp
        async/async_store.hpp
        async/batch_read_args.hpp
        async/bit_rate_stats.hpp
        async/task_scheduler.hpp
        async/tasks.hpp
        codec/codec.hpp
        codec/encode_common.hpp
        codec/codec-inl.hpp
        codec/core.hpp
        codec/lz4.hpp
        codec/magic_words.hpp
        codec/passthrough.hpp
        codec/protobuf_mappings.hpp
        codec/slice_data_sink.hpp
        codec/segment_header.hpp
        codec/segment_identifier.hpp
        codec/typed_block_encoder_impl.hpp
        codec/zstd.hpp
        column_store/block.hpp
        column_store/chunked_buffer.hpp
        column_store/column_data.hpp
        column_store/column_data_random_accessor.hpp
        column_store/column.hpp
        column_store/column_algorithms.hpp
        column_store/column_reslicer.hpp
        column_store/key_segment.hpp
        column_store/memory_segment.hpp
        column_store/memory_segment_impl.hpp
        column_store/row_ref.hpp
        column_store/string_pool.hpp
        column_store/segment_reslicer.hpp
        column_store/segment_utils.hpp
        column_store/memory_segment_pretty_print.hpp
        entity/atom_key.hpp
        entity/compact_data_info.hpp
        entity/frame_and_descriptor.hpp
        entity/index_range.hpp
        entity/key.hpp
        entity/metrics.hpp
        entity/arrow_pandas_norm.hpp
        entity/data_error.hpp
        entity/descriptors.hpp
        entity/proto_encoding.hpp
        entity/proto_storage.hpp
        entity/native_tensor.hpp
        entity/normalization_utils.hpp
        entity/output_format.hpp
        entity/performance_tracing.hpp
        entity/protobuf_mappings.hpp
        entity/read_result.hpp
        entity/ref_key.hpp
        entity/serialized_key.hpp
        entity/stage_result.hpp
        entity/stage_result.cpp
        entity/type_conversion.hpp
        entity/types.hpp
        entity/type_utils.hpp
        entity/types_proto.hpp
        entity/types-inl.hpp
        entity/variant_key.hpp
        entity/versioned_item.hpp
        entity/descriptor_item.hpp
        entity/field_collection.hpp
        entity/field_collection_proto.hpp
        log/log.hpp
        log/console_sink.hpp
        log/trace.hpp
        pipeline/column_mapping.hpp
        pipeline/column_stats_types.hpp
        pipeline/column_stats.hpp
        pipeline/column_stats_filter.hpp
        pipeline/column_stats_dispatch.hpp
        pipeline/frame_slice.hpp
        pipeline/frame_utils.hpp
        pipeline/index_fields.hpp
        pipeline/index_segment_reader.hpp
        pipeline/index_utils.hpp
        pipeline/index_writer.hpp
        pipeline/input_frame.hpp
        pipeline/pandas_output_frame.hpp
        pipeline/output_config.hpp
        pipeline/pipeline_common.hpp
        pipeline/pipeline_utils.hpp
        pipeline/query.hpp
        pipeline/read_options.hpp
        pipeline/read_pipeline.hpp
        pipeline/slicing.hpp
        pipeline/streaming_read_generator.hpp
        pipeline/string_pool_utils.hpp
        pipeline/value.hpp
        pipeline/value_set.hpp
        pipeline/version_query.hpp
        pipeline/write_frame.hpp
        pipeline/write_options.hpp
        pipeline/string_reducers.hpp
        processing/aggregation_utils.hpp
        processing/component_manager.hpp
        processing/operation_dispatch.hpp
        processing/operation_dispatch_binary.hpp
        processing/operation_dispatch_ternary.hpp
        processing/operation_dispatch_unary.hpp
        processing/operation_types.hpp
        processing/signed_unsigned_comparison.hpp
        processing/processing_unit.hpp
        processing/bucketizer.hpp
        processing/clause.hpp
        processing/clause_fwd.hpp
        processing/clause_utils.hpp
        processing/clause_merge_update.hpp
        processing/clause_resample.hpp
        processing/named_aggregator.hpp
        processing/schema_combine.hpp
        processing/expression_context.hpp
        processing/expression_node.hpp
        processing/query_planner.hpp
        processing/sorted_aggregation.hpp
        processing/sorted_aggregation_impl.hpp
        processing/ternary_utils.hpp
        processing/unsorted_aggregation.hpp
        storage/async_storage.hpp
        storage/constants.hpp
        storage/common.hpp
        storage/config_resolvers.hpp
        storage/coalesced/multi_segment_header.hpp
        storage/coalesced/multi_segment_utils.hpp
        storage/failure_simulation.hpp
        storage/library.hpp
        storage/library_index.hpp
        storage/mock/storage_mock_client.hpp
        storage/azure/azure_client_interface.hpp
        storage/mock/azure_mock_client.hpp
        storage/azure/azure_client_impl.hpp
        storage/azure/azure_storage.hpp
        storage/lmdb/lmdb.hpp
        storage/lmdb/lmdb_client_interface.hpp
        storage/mock/lmdb_mock_client.hpp
        storage/lmdb/lmdb_client_impl.hpp
        storage/lmdb/lmdb_error_handling.hpp
        storage/lmdb/lmdb_storage.hpp
        storage/memory/memory_storage.hpp
        storage/memory/memory_storage.cpp
        storage/mongo/mongo_client.hpp
        storage/mongo/mongo_instance.hpp
        storage/mongo/mongo_client_interface.hpp
        storage/mock/mongo_mock_client.hpp
        storage/mongo/mongo_storage.hpp
        storage/object_store_utils.hpp
        storage/file/file_store.hpp
        storage/file/mapped_file_storage.hpp
        storage/file_backed/file_backed_storage.hpp
        storage/file_backed/posix_interface.hpp
        storage/file_backed/real_posix.hpp
        storage/single_file_storage.hpp
        storage/s3/nfs_backed_storage.hpp
        storage/s3/s3_client_interface.hpp
        storage/s3/s3_storage_tool.hpp
        storage/s3/s3_settings.hpp
        storage/s3/s3_retry_strategy.hpp
        storage/mock/s3_mock_client.hpp
        storage/storage_factory.hpp
        storage/storage_options.hpp
        storage/storage.hpp
        storage/storage_override.hpp
        storage/store.hpp
        storage/storage_utils.hpp
        stream/aggregator.hpp
        stream/aggregator-inl.hpp
        stream/incompletes.hpp
        stream/merge_utils.hpp
        stream/piloted_clock.hpp
        stream/index_aggregator.hpp
        stream/index.hpp
        stream/merge.hpp
        stream/protobuf_mappings.hpp
        stream/row_builder.hpp
        stream/schema.hpp
        stream/segment_aggregator.hpp
        stream/stream_reader.hpp
        stream/stream_sink.hpp
        stream/stream_source.hpp
        stream/stream_utils.hpp
        stream/stream_writer.hpp
        toolbox/query_stats.hpp
        util/allocator.hpp
        util/allocation_tracing.hpp
        util/bitset.hpp
        util/buffer.hpp
        util/buffer_pool.hpp
        util/clock.hpp
        util/collection_utils.hpp
        util/configs_map.hpp
        util/constants.hpp
        util/constructors.hpp
        util/container_filter_wrapper.hpp
        util/cursored_buffer.hpp
        util/cursor.hpp
        util/decimal.hpp
        util/encoding_conversion.hpp
        util/exception_utils.hpp
        util/exponential_backoff.hpp
        util/flatten_utils.hpp
        util/format_bytes.hpp
        util/format_date.hpp
        util/gil_release.hpp
        util/hash.hpp
        util/spinlock.hpp
        util/key_utils.hpp
        util/lock_table.hpp
        util/lossless_cast.hpp
        util/lru_cache.hpp
        util/magic_num.hpp
        util/movable_priority_queue.hpp
        util/memory_mapped_file.hpp
        util/name_validation.hpp
        util/native_handler.hpp
        util/offset_string.hpp
        util/optional_defaults.hpp
        util/pb_util.hpp
        util/perfetto_utils.hpp
        util/preconditions.hpp
        util/preprocess.hpp
        util/ranges_from_future.hpp
        util/regex_filter.hpp
        util/segment_residency_tracker.hpp
        util/simple_string_hash.hpp
        util/slab_allocator.hpp
        util/sparse_utils.hpp
        util/storage_lock.hpp
        util/reliable_storage_lock.hpp
        util/reliable_storage_lock-inl.hpp
        util/string_stat_encoding.hpp
        util/string_utils.hpp
        util/thread_cached_int.hpp
        util/timeouts.hpp
        util/timer.hpp
        util/trace.hpp
        util/type_traits.hpp
        util/variant.hpp
        version/admission_handler.hpp
        version/de_dup_map.hpp
        version/op_log.hpp
        version/merge_options.hpp
        version/schema_checks.hpp
        version/snapshot.hpp
        version/version_constants.hpp
        version/version_core.hpp
        version/version_core_internal.hpp
        version/versioned_engine.hpp
        version/version_functions.hpp
        version/version_log.hpp
        version/version_map_batch_methods.hpp
        version/version_map_entry.hpp
        version/version_map.hpp
        version/version_store_objects.hpp
        version/version_utils.hpp
        # CPP files
        arrow/arrow_handlers.cpp
        arrow/arrow_c_interface.cpp
        arrow/arrow_schema_utils.cpp
        arrow/arrow_utils.cpp
        async/async_store.cpp
        async/bit_rate_stats.cpp
        async/task_scheduler.cpp
        async/tasks.cpp
        codec/codec.cpp
        codec/encode_v1.cpp
        codec/encode_v2.cpp
        codec/encoded_field.cpp
        codec/protobuf_mappings.cpp
        codec/segment.cpp
        codec/segment_header.cpp
        column_store/block.cpp
        column_store/chunked_buffer.cpp
        column_store/column.cpp
        column_store/column_data.cpp
        column_store/column_reslicer.cpp
        column_store/column_data_random_accessor.cpp
        column_store/key_segment.cpp
        column_store/memory_segment.cpp
        column_store/memory_segment_impl.cpp
        column_store/segment_reslicer.cpp
        column_store/segment_utils.cpp
        column_store/statistics.hpp
        column_store/string_pool.cpp
        entity/compact_data_info.cpp
        entity/data_error.cpp
        entity/field_collection.cpp
        entity/arrow_pandas_norm.cpp
        entity/field_collection_proto.cpp
        entity/key.cpp
        entity/metrics.cpp
        entity/normalization_utils.cpp
        entity/performance_tracing.cpp
        entity/protobuf_mappings.cpp
        entity/types.cpp
        entity/type_utils.cpp
        entity/types_proto.cpp
        log/log.cpp
        pipeline/column_mapping.cpp
        pipeline/column_stats.cpp
        pipeline/column_stats_filter.cpp
        pipeline/column_stats_dispatch.cpp
        pipeline/frame_slice.cpp
        pipeline/frame_utils.cpp
        pipeline/index_segment_reader.cpp
        pipeline/index_utils.cpp
        pipeline/input_frame.cpp
        pipeline/pipeline_context.cpp
        pipeline/pipeline_utils.cpp
        pipeline/query.cpp
        pipeline/read_frame.cpp
        pipeline/read_pipeline.cpp
        pipeline/read_query.hpp
        pipeline/read_query.cpp
        pipeline/slicing.cpp
        pipeline/streaming_read_generator.cpp
        pipeline/string_pool_utils.cpp
        pipeline/value_set.cpp
        pipeline/write_frame.cpp
        processing/processing_unit.cpp
        processing/aggregation_utils.cpp
        processing/clause.cpp
        processing/clause_compact_data.cpp
        processing/clause_merge_update.cpp
        processing/clause_rename_columns.cpp
        processing/clause_resample.cpp
        processing/clause_utils.cpp
        processing/schema_combine.cpp
        processing/component_manager.cpp
        processing/expression_node.cpp
        processing/operation_dispatch.cpp
        processing/operation_dispatch_unary.cpp
        processing/operation_dispatch_binary.cpp
        processing/operation_dispatch_binary_eq.cpp
        processing/operation_dispatch_binary_neq.cpp
        processing/operation_dispatch_binary_gt.cpp
        processing/operation_dispatch_binary_gte.cpp
        processing/operation_dispatch_binary_lt.cpp
        processing/operation_dispatch_binary_lte.cpp
        processing/operation_dispatch_binary_operator_plus.cpp
        processing/operation_dispatch_binary_operator_minus.cpp
        processing/operation_dispatch_binary_operator_times.cpp
        processing/operation_dispatch_binary_operator_divide.cpp
        processing/operation_dispatch_binary_operator_pow.cpp
        processing/operation_dispatch_ternary.cpp
        processing/query_planner.cpp
        processing/sorted_aggregation.cpp
        processing/sorted_aggregation_count.cpp
        processing/sorted_aggregation_first.cpp
        processing/sorted_aggregation_last.cpp
        processing/sorted_aggregation_max.cpp
        processing/sorted_aggregation_mean.cpp
        processing/sorted_aggregation_min.cpp
        processing/sorted_aggregation_sum.cpp
        processing/unsorted_aggregation.cpp
        storage/config_resolvers.cpp
        storage/azure/azure_storage.cpp
        storage/azure/azure_client_impl.cpp
        storage/mock/azure_mock_client.cpp
        storage/mock/lmdb_mock_client.cpp
        storage/lmdb/lmdb_client_impl.cpp
        storage/lmdb/lmdb_error_handling.cpp
        storage/lmdb/lmdb_storage.cpp
        storage/file/mapped_file_storage.cpp
        storage/file_backed/file_backed_storage.cpp
        storage/file_backed/posix_interface.cpp
        storage/file_backed/real_posix.cpp
        storage/mongo/mongo_client.cpp
        storage/mongo/mongo_instance.cpp
        storage/mock/mongo_mock_client.cpp
        storage/mongo/mongo_storage.cpp
        storage/s3/nfs_backed_storage.cpp
        storage/s3/ec2_utils.cpp
        storage/s3/s3_api.cpp
        storage/s3/s3_retry_strategy.cpp
        storage/s3/s3_client_impl.cpp
        storage/mock/s3_mock_client.cpp
        storage/s3/s3_storage.cpp
        storage/s3/s3_storage_tool.cpp
        storage/s3/s3_client_wrapper.cpp
        storage/s3/s3_client_wrapper.hpp
        storage/storage_factory.cpp
        storage/storage_utils.cpp
        stream/aggregator.cpp
        stream/incompletes.cpp
        stream/index.cpp
        stream/piloted_clock.cpp
        stream/protobuf_mappings.cpp
        stream/schema.cpp
        toolbox/query_stats.cpp
        util/allocator.cpp
        util/allocation_tracing.cpp
        util/bitset.cpp
        util/buffer_pool.cpp
        util/decimal.cpp
        util/error_code.cpp
        util/global_lifetimes.cpp
        util/lambda_inlining.hpp
        util/name_validation.cpp
        util/offset_string.cpp
        util/perfetto_utils.cpp
        util/sparse_utils.cpp
        util/string_stat_encoding.cpp
        util/string_utils.cpp
        util/trace.cpp
        util/type_handler.cpp
        util/format_date.cpp
        util/gil_release.cpp
        version/admission_handler.cpp
        version/key_block.hpp
        version/key_block.cpp
        version/local_versioned_engine_internal.hpp
        version/local_versioned_engine.cpp
        version/local_versioned_engine_compaction.cpp
        version/local_versioned_engine_read.cpp
        version/local_versioned_engine_write.cpp
        version/schema_checks.cpp
        version/op_log.cpp
        version/merge_options.cpp
        version/snapshot.cpp
        version/symbol_list.cpp
        version/version_core.cpp
        version/version_core_compaction.cpp
        version/version_core_maintenance.cpp
        version/version_core_merge_update.cpp
        version/version_core_read.cpp
        version/version_core_write.cpp
        version/version_utils.cpp
        version/version_map_batch_methods.cpp
        version/version_tasks.cpp
)
if (WIN32)
    list(APPEND arcticdb_srcs log/console_sink.cpp)
endif()
strip_fd_from_compile_object()
set_pdb_name_per_translation_unit(${arcticdb_srcs})

add_library(arcticdb_core_object OBJECT ${arcticdb_srcs})

target_compile_definitions(
        arcticdb_core_object
        PUBLIC
            # Disable default api so both UTF-8 and UTF-32 can be supported
            PCRE2_CODE_UNIT_WIDTH=0
            ENTT_ID_TYPE=std::uint64_t
)

if(${ARCTICDB_USE_PCH})
    message(STATUS "Using precompiled headers for target arcticdb_core_object")
    set(BASE_PCH
        # STL
        <memory>
        <cstdint>
        <unordered_map>
        <vector>
        <stdexcept>
        <string>
        <array>
        <variant>
        <optional>
        <type_traits>
        <cstddef>
        <climits>
        <mutex>
        <string_view>
        <chrono>
        <atomic>
        <limits>
        <cstdlib>
        <utility>
        <iomanip>
        <sstream>
        <ctime>
        <map>
        <unordered_set>
        <iostream>
        <cassert>
        <functional>
        <list>
        <random>
        <fstream>
        <any>
        <cstdio>
        <algorithm>
        <queue>
        <exception>
        <deque>
        <ranges>
        <shared_mutex>
        <set>
        <thread>
        <filesystem>
        <typeinfo>
        <concepts>
        <numeric>

        # Boost
        <boost/iterator_adaptors.hpp>
        <boost/circular_buffer.hpp>
        <boost/core/noncopyable.hpp>
        <boost/algorithm/string.hpp>
        <boost/container/small_vector.hpp>
        <boost/iterator/iterator_facade.hpp>
        <boost/noncopyable.hpp>

        # Proto
        <google/protobuf/io/zero_copy_stream_impl.h>
        <google/protobuf/text_format.h>
        <google/protobuf/any.pb.h>
        <google/protobuf/any.h>
        <google/protobuf/util/message_differencer.h>
        <google/protobuf/arena.h>

        # Proto generated
        <descriptors.pb.h>
        <storage.pb.h>
        <lmdb_storage.pb.h>
        <mapped_file_storage.pb.h>
        <encoding.pb.h>
        <in_memory_storage.pb.h>
        <mongo_storage.pb.h>
        <s3_storage.pb.h>
        <utils.pb.h>
        <config.pb.h>
        <azure_storage.pb.h>
        <nfs_backed_storage.pb.h>

        # Folly
        <folly/Function.h>
        <folly/hash/Hash.h>
        <folly/Range.h>
        <folly/container/Enumerate.h>
        <folly/Poly.h>
        <folly/ScopeGuard.h>
        <folly/portability/Time.h>
        <folly/gen/Base.h>


        # FMT
        <fmt/core.h>
        <fmt/format.h>
        <fmt/compile.h>
        <fmt/std.h>

        # SPD Log
        <spdlog/spdlog.h>

        # Bit Magic
        <bitmagic/bm.h>
        <bitmagic/bmserial.h>

        # Misc
        <ankerl/unordered_dense.h>
        <third_party/recycle/src/recycle/shared_pool.hpp>
        <xxhash.h>
        <pcre2.h>
    )
    target_precompile_headers(arcticdb_core_object PRIVATE ${BASE_PCH})
elseif(ARCTICDB_ENABLE_CLANG_STL_PCH)
    message(STATUS "Using Clang STL/third-party precompiled headers for target arcticdb_core_object")
    # Stable STL and third-party headers only — intentionally excludes generated *.pb.h and in-tree
    # ArcticDB headers so header edits never invalidate the PCH or regress ccache rebuilds.
    set(ARCTICDB_STL_PCH_HEADERS
        # STL
        <algorithm>
        <any>
        <array>
        <atomic>
        <cassert>
        <chrono>
        <climits>
        <concepts>
        <cstddef>
        <cstdint>
        <cstdio>
        <cstdlib>
        <ctime>
        <deque>
        <exception>
        <filesystem>
        <fstream>
        <functional>
        <iomanip>
        <iostream>
        <limits>
        <list>
        <map>
        <memory>
        <mutex>
        <numeric>
        <optional>
        <queue>
        <random>
        <ranges>
        <set>
        <shared_mutex>
        <span>
        <sstream>
        <stdexcept>
        <string>
        <string_view>
        <thread>
        <tuple>
        <type_traits>
        <typeinfo>
        <unordered_map>
        <unordered_set>
        <utility>
        <variant>
        <vector>

        # Boost
        <boost/algorithm/string.hpp>
        <boost/circular_buffer.hpp>
        <boost/container/small_vector.hpp>
        <boost/core/noncopyable.hpp>
        <boost/iterator/iterator_facade.hpp>
        <boost/iterator_adaptors.hpp>
        <boost/thread/tss.hpp>

        # Folly
        <folly/Function.h>
        <folly/Poly.h>
        <folly/Range.h>
        <folly/ScopeGuard.h>
        <folly/container/Enumerate.h>
        <folly/gen/Base.h>
        <folly/hash/Hash.h>
        <folly/portability/Time.h>

        # FMT
        <fmt/compile.h>
        <fmt/core.h>
        <fmt/format.h>
        <fmt/ostream.h>
        <fmt/ranges.h>
        <fmt/std.h>

        # SPD Log
        <spdlog/spdlog.h>

        # Bit Magic
        <bitmagic/bm.h>
        <bitmagic/bmalgo.h>
        <bitmagic/bmserial.h>

        # Misc
        <ankerl/unordered_dense.h>
        <xxhash.h>
        <pcre2.h>
    )
    target_precompile_headers(arcticdb_core_object PRIVATE ${ARCTICDB_STL_PCH_HEADERS})
    target_compile_options(arcticdb_core_object PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
endif()

if (WIN32)
    target_compile_options(
        arcticdb_core_object
        PRIVATE
            /W4
            # The distribution on conda-forge only uses the source code of ArcticDB itself
            # without submodules and dependencies from `vcpkg` or `third_party`.
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/vcpkg>
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/third_party>
            /Zc:__cplusplus #needed to get the correct __cplusplus macro value
    )
endif()

set (arcticdb_core_libraries
        arcticdb_proto
        xxHash::xxHash
        prometheus-cpp::push
        prometheus-cpp::pull
        unordered_dense::unordered_dense
        ${standard_libraries}
        fmt::fmt
        protobuf::libprotobuf
        ${LZ4_LIBRARY}
        ${Zstd_LIBRARY}
        ${ARCTICDB_MONGO_LIBS}
        spdlog::spdlog
        Folly::folly # Transitively includes: double-conversion, gflags, glog, libevent, libssl, libcrypto, libiberty
        Azure::azure-identity
        Azure::azure-storage-blobs
        sparrow::sparrow
        PCRE2::8BIT
        PCRE2::32BIT
)

if(${ARCTICDB_ENABLE_PERFORMANCE_SAMPLING})
    message(STATUS "ArcticDB performance sampling enabled. Linking against perfetto.")
    list(APPEND arcticdb_core_libraries unofficial::perfetto::perfetto)
endif()

if(${ARCTICDB_COUNT_ALLOCATIONS})
    list(APPEND arcticdb_core_libraries
            cpptrace::cpptrace
    )
endif()

if(ARCTICDB_MIMALLOC_ENABLED)
    list(APPEND arcticdb_core_libraries ${ARCTICDB_MIMALLOC_TARGET})
endif()

# Dependencies expose different names of their libraries depending
# on their origin (i.e. vendored source or packages on conda-forge).
if(${ARCTICDB_USING_CONDA})

    list (APPEND arcticdb_core_libraries
        msgpack-c
        # Use the patched static lmdb target (cpp/third_party/lmdbcxx) rather than
        # the conda-provided shared library.  The conda-forge lmdb package does not
        # include the CVE-2019-16224..16228 security patches (they were never
        # upstreamed), so we must use our own patched build on all platforms.
        lmdb
    )
    if(${BUILD_WITH_REMOTERY})
        list (APPEND arcticdb_core_libraries
            ${remotery_LIBRARY}
        )
    endif()
else()

    list (APPEND arcticdb_core_libraries
        msgpackc-cxx
        EnTT::EnTT
        lmdb
    )
    if(${BUILD_WITH_REMOTERY})
        list (APPEND arcticdb_core_libraries
            remotery_static
        )
    endif()
endif()

if (NOT WIN32)

    if (NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        list (APPEND arcticdb_core_libraries stdc++fs)
    endif()

    if(${ARCTICDB_BUILD_LINK_STDLIB})
        # Can be useful for local development. Should never be necessary when building for a release.
        message("Linking against std lib")
        list (APPEND arcticdb_core_libraries stdc++)
    endif()

    list (APPEND arcticdb_core_libraries
            dl
            ${Sasl2_LIBRARY}
            )
endif ()

find_package(Boost REQUIRED COMPONENTS thread)
list (APPEND arcticdb_core_libraries Boost::thread)

list (APPEND arcticdb_core_libraries Threads::Threads) # comes last for weakreference resolution pthread_atexit in folly

set(arcticdb_core_includes
    ${BITMAGIC_INCLUDE_DIRS}
)

if (SSL_LINK)
    message("Linking against SSL")
    find_package(OpenSSL REQUIRED)
    list(APPEND arcticdb_core_libraries OpenSSL::SSL)
    if (NOT WIN32)
        list(APPEND arcticdb_core_libraries ${KERBEROS_LIBRARY})
        list(APPEND arcticdb_core_includes  ${KERBEROS_INCLUDE_DIR})
    endif()
endif ()
target_link_libraries(arcticdb_core_object PUBLIC ${arcticdb_core_libraries})

target_include_directories(arcticdb_core_object
        PRIVATE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>
        # Proto files are generated in the parent build directory
        $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/../>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/../proto/arcticc/pb2/proto/>
        # For IDE resolution
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>
        ${arcticdb_core_includes}
        )

# Add `third_party` include directories (only used for vcpkg builds) so that headers can
# be included without a compile-time check on `ARCTICDB_USING_CONDA` in the source files.
if(NOT ${ARCTICDB_USING_CONDA})
    # `semimap.h` is at `third_party/semimap/semimap.h`, so we need `third_party` in the path
    # to allow <semimap/semimap.h> to resolve correctly
    set(THIRD_PARTY_INCLUDE_DIRS
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../third_party>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../third_party/lmdbcxx>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../third_party/recycle/src>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../third_party/Remotery/lib>
    )
    target_include_directories(arcticdb_core_object PRIVATE ${THIRD_PARTY_INCLUDE_DIRS})
endif()

if(ARCTICDB_THIN_ARCHIVES)
    # Override archive creation to use thin archives (store paths, not data).
    # Skip ranlib: qcT already builds the symbol index for GNU ld, and qcST skips it for mold / lld >= 15.
    find_program(_ARCTICDB_LLVM_AR NAMES llvm-ar)
    if(_ARCTICDB_LLVM_AR)
        set(_ARCTICDB_THIN_AR "${_ARCTICDB_LLVM_AR}")
    else()
        set(_ARCTICDB_THIN_AR "<CMAKE_AR>")
    endif()
    if(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX)
        # mold and lld >= 15 read thin-archive members directly without a symbol table; S skips writing the index.
        set(_ARCTICDB_THIN_AR_FLAGS "qcST")
    else()
        # GNU ld and lld < 15 need the archive symbol index; llvm-ar qcT is much faster than GNU ar qcT.
        set(_ARCTICDB_THIN_AR_FLAGS "qcT")
    endif()
    set(CMAKE_CXX_ARCHIVE_CREATE "${_ARCTICDB_THIN_AR} ${_ARCTICDB_THIN_AR_FLAGS} <TARGET> <LINK_FLAGS> <OBJECTS>")
    set(CMAKE_CXX_ARCHIVE_FINISH "true")
    set(CMAKE_C_ARCHIVE_CREATE   "${_ARCTICDB_THIN_AR} ${_ARCTICDB_THIN_AR_FLAGS} <TARGET> <LINK_FLAGS> <OBJECTS>")
    set(CMAKE_C_ARCHIVE_FINISH   "true")
    message(STATUS "Using thin archives: ${_ARCTICDB_THIN_AR} ${_ARCTICDB_THIN_AR_FLAGS}")
endif()

# Pure-C++ header and compile-definition usage requirements of arcticdb_core_object (no link libraries or objects).
add_library(arcticdb_core_headers INTERFACE)
target_compile_definitions(
        arcticdb_core_headers INTERFACE PCRE2_CODE_UNIT_WIDTH=0 ENTT_ID_TYPE=std::uint64_t
)
target_include_directories(
        arcticdb_core_headers INTERFACE
        "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>"
        "$<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>"
        "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>"
        "$<BUILD_INTERFACE:${PROJECT_BINARY_DIR}>"
        "$<BUILD_INTERFACE:${PROJECT_BINARY_DIR}/proto/arcticc/pb2/proto/>"
        "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)

# The pure-C++ usage requirements of arcticdb_core_object without its object files, for targets that must compile
# against core headers without carrying a second copy of its objects or pulling in Python/pybind11.
add_library(arcticdb_core_usage INTERFACE)
target_link_libraries(arcticdb_core_usage INTERFACE arcticdb_core_headers ${arcticdb_core_libraries})

# Pure-C++ static archive of arcticdb_core_object (no Python/pybind11), kept for downstream consumers.
add_library(arcticdb_core_cpp_static STATIC $<TARGET_OBJECTS:arcticdb_core_object>)
target_link_libraries(arcticdb_core_cpp_static PUBLIC arcticdb_core_usage)

if(ARCTICDB_DEV_SHARED_LIBS)
    function(_arcticdb_hide_static_gflags target_name visibility)
        # vcpkg builds libglog.a with -fvisibility=hidden while libgflags.a has default visibility.
        # Hiding static gflags on arcticdb_core_dev and propagating PUBLIC ensures neither dev shared
        # libraries nor downstream targets (arcticdb_ext, test_*, benchmarks) export gflags symbols.
        if(APPLE)
            if(TARGET gflags::gflags_static)
                target_link_options(${target_name} ${visibility} "LINKER:-load_hidden,$<TARGET_FILE:gflags::gflags_static>")
            elseif(TARGET gflags_static)
                target_link_options(${target_name} ${visibility} "LINKER:-load_hidden,$<TARGET_FILE:gflags_static>")
            endif()
        elseif(NOT WIN32)
            target_link_options(${target_name} ${visibility}
                "LINKER:--exclude-libs,libgflags.a:libgflags_debug.a:libgflags_nothreads.a:libgflags_nothreads_debug.a"
            )
        endif()
    endfunction()

    # Local-dev shared core library: bundles all core objects and whole-archive arcticdb_proto so dev binaries
    # link dynamically without duplicating core objects or protobuf descriptor registrations.
    if(ARCTICDB_USING_CONDA)
        # Conda third-party libraries are already shared (.so/.dylib); keep static arcticdb_proto and lmdb PRIVATE.
        set(_arcticdb_core_dev_conda_public_libs ${arcticdb_core_libraries})
        list(REMOVE_ITEM _arcticdb_core_dev_conda_public_libs arcticdb_proto lmdb)
        add_library(arcticdb_core_dev SHARED $<TARGET_OBJECTS:arcticdb_core_object>)
        target_link_libraries(arcticdb_core_dev
                PRIVATE
                    $<LINK_LIBRARY:WHOLE_ARCHIVE,arcticdb_proto>
                    lmdb
                PUBLIC
                    arcticdb_core_headers
                    $<COMPILE_ONLY:arcticdb_core_usage>
                    ${AWSSDK_LINK_LIBRARIES}
                    ${_arcticdb_core_dev_conda_public_libs}
        )
    else()
        # vcpkg third-party libraries are static archives. Keep them PRIVATE in arcticdb_core_dev so stateful
        # singletons (AWSSDK/Aws::Crt, spdlog, Folly, protobuf, etc.) exist once in libarcticdb_core_dev,
        # propagating only compile-time usage requirements via $<COMPILE_ONLY:...>.
        set(_arcticdb_core_dev_anchors "${CMAKE_CURRENT_BINARY_DIR}/arcticdb_core_dev_anchors.cpp")
        file(GENERATE OUTPUT "${_arcticdb_core_dev_anchors}" CONTENT
"#include <folly/executors/FunctionScheduler.h>

namespace arcticdb::detail {
// Pull FunctionScheduler.cpp.o from static libfolly.a into libarcticdb_core_dev so
// downstream targets (e.g. ReliableStorageLock users) resolve it without linking libfolly.a.
bool arcticdb_dev_shared_anchor_function_scheduler(folly::FunctionScheduler& scheduler) {
    return scheduler.start();
}
} // namespace arcticdb::detail
"
        )
        add_library(_arcticdb_awssdk_usage INTERFACE)
        target_link_libraries(_arcticdb_awssdk_usage INTERFACE ${AWSSDK_LINK_LIBRARIES})

        set(_arcticdb_core_dev_private_libs ${arcticdb_core_libraries})
        list(REMOVE_ITEM _arcticdb_core_dev_private_libs arcticdb_proto)
        # Downstream targets only link stateless/hidden-visibility archives that libarcticdb_core_dev cannot
        # re-export (fmt, glog) or header-template deps not instantiated in core (PCRE2::32BIT).
        set(_arcticdb_core_dev_public_libs fmt::fmt PCRE2::32BIT Threads::Threads)
        if(TARGET glog::glog)
            list(APPEND _arcticdb_core_dev_public_libs glog::glog)
        endif()

        add_library(arcticdb_core_dev SHARED $<TARGET_OBJECTS:arcticdb_core_object> "${_arcticdb_core_dev_anchors}")
        target_link_libraries(arcticdb_core_dev
                PRIVATE
                    $<LINK_LIBRARY:WHOLE_ARCHIVE,arcticdb_proto>
                    ${AWSSDK_LINK_LIBRARIES}
                    ${_arcticdb_core_dev_private_libs}
                PUBLIC
                    arcticdb_core_headers
                    $<COMPILE_ONLY:arcticdb_core_usage>
                    $<COMPILE_ONLY:_arcticdb_awssdk_usage>
                    ${_arcticdb_core_dev_public_libs}
        )
        _arcticdb_hide_static_gflags(arcticdb_core_dev PUBLIC)
    endif()
    # On Linux, compile dev executables with -fPIC (overriding -fPIE) so protobuf _default_instance_
    # globals link cleanly against shared libarcticdb_core_dev without R_X86_64_PC32 relocations.
    target_compile_options(arcticdb_core_dev INTERFACE
        $<$<AND:$<PLATFORM_ID:Linux>,$<STREQUAL:$<TARGET_PROPERTY:TYPE>,EXECUTABLE>>:-fPIC>
    )
endif()

add_library(arcticdb_core SHARED $<TARGET_OBJECTS:arcticdb_core_object>)

target_link_libraries(arcticdb_core PRIVATE
        ${arcticdb_core_libraries}
        ${AWSSDK_LINK_LIBRARIES}
        )

target_compile_definitions(arcticdb_core PUBLIC PCRE2_CODE_UNIT_WIDTH=0 ENTT_ID_TYPE=std::uint64_t)

GENERATE_EXPORT_HEADER(arcticdb_core)

## Shared Python-layer TUs (linked into both arcticdb_core_static and arcticdb_ext) ##
set(arcticdb_python_common_srcs
        column_store/column_utils.cpp
        entity/python_bindings_common.cpp
        python/numpy_buffer_holder.cpp
        python/python_bindings_common.cpp
        python/python_gil_hooks.cpp
        python/python_handlers.cpp
        python/python_strings.cpp
        python/python_to_tensor_frame.cpp
        python/python_utils.cpp
        python/python_write_handlers.cpp
        storage/library_manager.cpp
        storage/python_bindings_common.cpp
        toolbox/library_tool.cpp
        version/python_bindings_common.cpp
        version/version_store_api.cpp
        version/version_store_api_read.cpp
        version/version_store_api_write.cpp
)
set(arcticdb_python_common_headers
        column_store/column_utils.hpp
        entity/python_bindings_common.hpp
        python/numpy_buffer_holder.hpp
        python/python_bindings_common.hpp
        python/python_gil_hooks.hpp
        python/python_handler_data.hpp
        python/python_handlers.hpp
        python/python_handlers_common.hpp
        python/python_strings.hpp
        python/python_utils.hpp
        python/python_write_handlers.hpp
        python/tensor_to_py_array.hpp
        storage/library_manager.hpp
        storage/python_bindings_common.hpp
        toolbox/library_tool.hpp
        toolbox/storage_mover.hpp
        version/python_bindings_common.hpp
        version/version_store_api.hpp
)
set_pdb_name_per_translation_unit(${arcticdb_python_common_srcs})
add_library(arcticdb_python_common OBJECT ${arcticdb_python_common_srcs} ${arcticdb_python_common_headers})
if(${ARCTICDB_USE_PCH})
    message(STATUS "Using precompiled headers for target arcticdb_python_common")
    set(PYTHON_PCH
        <Python.h>
        <pybind11/stl.h>
        <pybind11/pybind11.h>
        <pybind11/numpy.h>
    )
    target_precompile_headers(arcticdb_python_common PRIVATE ${PYTHON_PCH})
elseif(ARCTICDB_ENABLE_CLANG_STL_PCH)
    message(STATUS "Using Clang STL/third-party precompiled headers for target arcticdb_python_common")
    set(ARCTICDB_STL_PYTHON_PCH_HEADERS
        ${ARCTICDB_STL_PCH_HEADERS}
        <Python.h>
        <pybind11/stl.h>
        <pybind11/pybind11.h>
        <pybind11/numpy.h>
    )
    target_precompile_headers(arcticdb_python_common PRIVATE ${ARCTICDB_STL_PYTHON_PCH_HEADERS})
    target_compile_options(arcticdb_python_common PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
endif()

if (WIN32)
    target_compile_options(
        arcticdb_python_common
        PRIVATE
            /W4
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/vcpkg>
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/third_party>
            /Zc:__cplusplus #needed to get the correct __cplusplus macro value
    )
endif()

add_library(arcticdb_python_common_usage INTERFACE)
target_link_libraries(arcticdb_python_common_usage
        INTERFACE
        arcticdb_core_usage
        pybind11::module # Transitively includes Python::Module or Python::Python as appropriate
        )
if(${ARCTICDB_PYTHON_EXPLICIT_LINK})
    # Even though python is transitive dependency MSVS builds fail if we don't link against python explicitly
    # TODO: Figure out why
    target_link_libraries(arcticdb_python_common_usage INTERFACE Python::Python)
endif()

target_link_libraries(arcticdb_python_common
        PUBLIC
        arcticdb_python_common_usage
        )

target_include_directories(arcticdb_python_common PRIVATE
        ${LIBMONGOCXX_STATIC_INCLUDE_DIRS}
        ${LIBBSONCXX_STATIC_INCLUDE_DIRS}
        ${BITMAGIC_INCLUDE_DIRS}
        )
if(NOT ${ARCTICDB_USING_CONDA})
    target_include_directories(arcticdb_python_common PRIVATE ${THIRD_PARTY_INCLUDE_DIRS})
endif()

if(ARCTICDB_DEV_SHARED_LIBS)
    add_library(arcticdb_python_common_dev SHARED $<TARGET_OBJECTS:arcticdb_python_common>)
    target_link_libraries(arcticdb_python_common_dev
            PUBLIC
            arcticdb_core_dev
            pybind11::module
            )
    if(${ARCTICDB_PYTHON_EXPLICIT_LINK})
        target_link_libraries(arcticdb_python_common_dev PUBLIC Python::Python)
    endif()
endif()

# Full static library combining the pure-C++ core objects and the shared Python-layer objects, preserving
# compatibility for external consumers (e.g. arcticdb-enterprise) without compiling
# the ArcticDB-only */python_bindings*.cpp translation units.
add_library(arcticdb_core_static STATIC
        $<TARGET_OBJECTS:arcticdb_core_object>
        $<TARGET_OBJECTS:arcticdb_python_common>
)

target_link_libraries(arcticdb_core_static
        PUBLIC
        arcticdb_python_common_usage
        )

if(ARCTICDB_MIMALLOC_ENABLED)
    if("${ARCTICDB_PYBIND11_INTERNALS_KIND}" STREQUAL "")
        message(FATAL_ERROR
            "ARCTICDB_PYBIND11_INTERNALS_KIND must be non-empty when mimalloc is enabled "
            "(to build without mimalloc, pass -DARCTICDB_USE_MIMALLOC=OFF)."
        )
    endif()
    # pybind11 shares its internals with every module that has the same internals ID, and those modules
    # free each other's allocations, so arcticdb_ext gets an ID of its own. Propagated via
    # arcticdb_python_common_usage (into arcticdb_python_common, arcticdb_python, arcticdb_ext,
    # test_unit_arcticdb, and arcticdb_core_static) so every pybind11 TU shares the same ID, while
    # arcticdb_core_object stays Python-free.
    target_compile_definitions(
        arcticdb_python_common_usage
        INTERFACE "PYBIND11_INTERNALS_KIND=\"${ARCTICDB_PYBIND11_INTERNALS_KIND}\""
    )
endif()

## ArcticDB-only pybind11 module bindings, private to arcticdb_ext ##
set(arcticdb_python_srcs
        async/python_bindings.cpp
        codec/python_bindings.cpp
        column_store/python_bindings.cpp
        storage/python_bindings.cpp
        stream/python_bindings.cpp
        toolbox/python_bindings.cpp
        version/python_bindings.cpp
        version/python_bindings_query.cpp
        version/python_bindings_store_read.cpp
        version/python_bindings_store_write.cpp
        util/python_bindings.cpp
)
set(arcticdb_python_headers
        python/adapt_read_dataframe.hpp
        python/reader.hpp
)
set_pdb_name_per_translation_unit(${arcticdb_python_srcs})
# OBJECT, not STATIC: arcticdb_ext is its only consumer, so skip archiving libarcticdb_python.a and feed
# its objects directly into arcticdb_ext.
add_library(arcticdb_python OBJECT ${arcticdb_python_srcs} ${arcticdb_python_headers})
if(${ARCTICDB_USE_PCH})
    message(STATUS "Using precompiled headers for target arcticdb_python")
    target_precompile_headers(arcticdb_python PRIVATE ${PYTHON_PCH})
elseif(ARCTICDB_ENABLE_CLANG_STL_PCH)
    message(STATUS "Using Clang STL/third-party precompiled headers for target arcticdb_python")
    target_precompile_headers(arcticdb_python PRIVATE ${ARCTICDB_STL_PYTHON_PCH_HEADERS})
    target_compile_options(arcticdb_python PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
endif()

if (WIN32)
    target_compile_options(
        arcticdb_python
        PRIVATE
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/vcpkg>
            $<$<NOT:$<BOOL:${ARCTICDB_USING_CONDA}>>:/external:I${CMAKE_SOURCE_DIR}/third_party>
            /Zc:__cplusplus #needed to get the correct __cplusplus macro value
    )
endif()

# arcticdb_python_common_usage rather than arcticdb_core_static: arcticdb_ext consumes $<TARGET_OBJECTS:...>
# directly (or links arcticdb_python_common_dev when ARCTICDB_DEV_SHARED_LIBS=ON), avoiding building/archiving
# arcticdb_core_static.a only to unpack it. Order AWSSDK before arcticdb_python_common_usage (and its
# arcticdb_core_usage dep) so AWS static libs precede their transitive deps (libcurl, OpenSSL, zlib, Threads)
# on single-pass static linkers.
if(ARCTICDB_DEV_SHARED_LIBS)
    target_link_libraries(arcticdb_python
            PUBLIC
            arcticdb_python_common_dev
            )
else()
    target_link_libraries(arcticdb_python
            PUBLIC
            ${AWSSDK_LINK_LIBRARIES}
            arcticdb_python_common_usage
            )
endif()

target_include_directories(arcticdb_python PRIVATE
        ${LIBMONGOCXX_STATIC_INCLUDE_DIRS}
        ${LIBBSONCXX_STATIC_INCLUDE_DIRS}
        ${BITMAGIC_INCLUDE_DIRS}
        )
if(NOT ${ARCTICDB_USING_CONDA})
    target_include_directories(arcticdb_python PRIVATE ${THIRD_PARTY_INCLUDE_DIRS})
endif()


if (NOT WIN32)
    add_compile_options("-ftemplate-depth=1000")
    if(NOT ${ARCTICDB_USING_CONDA})
        # Compilers on conda-forge are relatively strict.
        # For now, we do not want to treat warnings as errors for those builds.
        add_compile_options("-Werror")
    endif()
endif ()

if(ARCTICDB_MIMALLOC_NEW_DELETE)
    set_pdb_name_per_translation_unit(util/mimalloc_override.cpp)
    # OBJECT library linked only into final targets (arcticdb_ext, test_unit_arcticdb), not arcticdb_core_static:
    # MSVC skips unused static-lib archive members so global operator new/delete overrides can be dropped, and
    # static-lib consumers shouldn't inherit global allocator overrides.
    add_library(arcticdb_mimalloc_override OBJECT util/mimalloc_override.cpp)
    target_link_libraries(arcticdb_mimalloc_override PRIVATE ${ARCTICDB_MIMALLOC_TARGET})
endif()

## arcticdb_ext python module
# This configures: linking to Python::Module + pybind, output pre-/suf-fix, -fvisibility=hidden, strip release build
set(arcticdb_pybind_module_src
        python/python_module.cpp
        python/arctic_version.cpp
)
set(arcticdb_pybind_module_headers python/arctic_version.hpp)
pybind11_add_module(arcticdb_ext MODULE ${arcticdb_pybind_module_src} ${arcticdb_pybind_module_headers})
if(ARCTICDB_DEV_SHARED_LIBS)
    # pybind11_add_module sets CXX_VISIBILITY_PRESET=hidden; override to default so exception
    # RTTI/typeinfo coalesces across libarcticdb_core_dev / libarcticdb_python_common_dev.
    set_target_properties(arcticdb_ext PROPERTIES CXX_VISIBILITY_PRESET default)
endif()
set_pdb_name_per_translation_unit(${arcticdb_pybind_module_src})
if(ARCTICDB_MIMALLOC_NEW_DELETE)
    target_sources(arcticdb_ext PRIVATE $<TARGET_OBJECTS:arcticdb_mimalloc_override>)
endif()

if (HIDE_LINKED_SYMBOLS AND NOT WIN32)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
        # ld64 has no --exclude-libs,ALL. Restrict exports to the Python module init
        # symbol so statically-linked deps (AWS SDK, folly, ...) are localized and
        # cannot be coalesced/preempted by another extension's copy — e.g. pyarrow's
        # bundled AWS SDK in libarrow, which otherwise causes an aws_fatal_assert
        # abort when libarrow is loaded first.
        set(_arcticdb_exported_symbols "${CMAKE_CURRENT_BINARY_DIR}/exported_symbols.txt")
        file(WRITE "${_arcticdb_exported_symbols}" "_PyInit_arcticdb_ext\n")

        # -dead_strip == --gc-sections.
        target_link_options(arcticdb_ext PRIVATE
            -Wl,-dead_strip
            -Wl,-exported_symbols_list,${_arcticdb_exported_symbols})
    else()
        # arcticdb_ext links arcticdb_core_object, arcticdb_python_common, and arcticdb_python as direct OBJECT
        # files (not .a archives), which --exclude-libs,ALL does not hide. Restrict dynamic
        # exports to the module init symbol so internal symbols stay hidden on ELF too.
        set(_arcticdb_version_script "${CMAKE_CURRENT_BINARY_DIR}/exported_symbols.map")
        file(GENERATE OUTPUT "${_arcticdb_version_script}" CONTENT "{\n  global:\n    PyInit_arcticdb_ext;\n  local:\n    *;\n};\n")
        set_property(TARGET arcticdb_ext APPEND PROPERTY LINK_DEPENDS "${_arcticdb_version_script}")
        target_link_options(arcticdb_ext PRIVATE
            -Wl,--exclude-libs,ALL
            -Wl,--gc-sections
            -Wl,--version-script,${_arcticdb_version_script})
    endif()
endif()

if(NOT ARCTICDB_DEV_SHARED_LIBS)
    target_sources(arcticdb_ext PRIVATE
            $<TARGET_OBJECTS:arcticdb_core_object>
            $<TARGET_OBJECTS:arcticdb_python_common>
            )
endif()
target_link_libraries(arcticdb_ext
        PRIVATE
        arcticdb_python)

if (WIN32)
    if(NOT ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
        target_link_options(arcticdb_ext PRIVATE $<$<CONFIG:Release>:/DEBUG>)
    endif()
    target_link_options(arcticdb_ext PRIVATE $<$<CONFIG:Release>:/OPT:REF>)
endif()

target_include_directories(arcticdb_ext
        PRIVATE
        ${LIBMONGOCXX_STATIC_INCLUDE_DIRS}
        ${LIBBSONCXX_STATIC_INCLUDE_DIRS}
        ${BITMAGIC_INCLUDE_DIRS}
        ${PYTHON_NUMPY_INCLUDE_DIR}
        ${AWSSDK_INCLUDE_DIRS}
        )

install(TARGETS arcticdb_ext
        LIBRARY DESTINATION . COMPONENT Python_Lib
        RUNTIME DESTINATION . COMPONENT Python_Lib)

set(_archive_debug_symbols_default ON)
if(DEFINED ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS} AND NOT "$ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}" STREQUAL "" AND NOT "$ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}")
    set(_archive_debug_symbols_default OFF)
endif()
option(
    ARCTICDB_ARCHIVE_DEBUG_SYMBOLS
    "Archive unstripped arcticdb_ext.gz debug symbols before stripping on Linux RelWithDebInfo builds"
    ${_archive_debug_symbols_default}
)

# Improves portability (in setup.py) by creating an explicit target that manually installs the library
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND "${CMAKE_BUILD_TYPE}" STREQUAL "RelWithDebInfo" AND NOT ${ARCTICDB_KEEP_DEBUG_SYMBOLS})
    # This is how we distribute the debug symbols separately on linux:
    # We create a gzipped copy of the .so before stripping it, which is uploaded by workflow here:
    # https://github.com/man-group/ArcticDB/blob/8ae5ef7a884a0bf7451b5da6f486e7eafe76273e/.github/workflows/build.yml#L164
    # Then we strip the .so and use it for the wheel

    set(_install_arcticdb_ext_dep arcticdb_ext)
    if(ARCTICDB_ARCHIVE_DEBUG_SYMBOLS)
        add_custom_command(OUTPUT arcticdb_ext.gz
                COMMAND bash -c "gzip -c $<TARGET_FILE:arcticdb_ext> >arcticdb_ext.gz"
                DEPENDS arcticdb_ext)
        set(_install_arcticdb_ext_dep arcticdb_ext.gz)
    endif()
    add_custom_target(install_arcticdb_ext
            ${CMAKE_STRIP} --strip-unneeded $<TARGET_FILE:arcticdb_ext>
                           -o ${CMAKE_INSTALL_PREFIX}/$<TARGET_FILE_NAME:arcticdb_ext>
            DEPENDS ${_install_arcticdb_ext_dep})
else()
    add_custom_target(install_arcticdb_ext
            ${CMAKE_COMMAND} -E copy $<TARGET_FILE:arcticdb_ext> ${CMAKE_INSTALL_PREFIX})
endif()

## Unit Tests ##
if(${TEST})
    unset(Python_USE_STATIC_LIBS)
    find_package(Python 3 COMPONENTS Interpreter Development REQUIRED)
    find_package(Arrow REQUIRED)
    if(WIN32 AND ARCTICDB_USING_CONDA)
        # conda-forge's rapidcheck is a DLL on Windows. Its headers use static data members defined in the library,
        # which cannot be imported from a DLL without dllimport annotations, so it is built statically from the submodule.
        block()
            set(BUILD_SHARED_LIBS OFF)
            set(RC_ENABLE_GTEST ON CACHE BOOL "" FORCE)
            # /Zi would write every object's debug info to one .pdb, which breaks parallel and sccache builds
            if(NOT ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
                set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT Embedded)
            endif()
            add_subdirectory(${CMAKE_SOURCE_DIR}/third_party/rapidcheck ${CMAKE_BINARY_DIR}/third_party/rapidcheck EXCLUDE_FROM_ALL)
        endblock()
    else()
        find_package(rapidcheck REQUIRED)
    endif()
    find_package(benchmark REQUIRED)

    python_utils_dump_vars_if_enabled("Python for test compilation")

    add_library(arcticdb_unit_test_compile_options INTERFACE)
    if(WIN32)
        # Fix gtest/folly unistd conflict until one of them fixes it. There's another copy for rapidcheck
        target_compile_options(arcticdb_unit_test_compile_options INTERFACE /FI "${CMAKE_CURRENT_SOURCE_DIR}/util/test/gtest.hpp")
    else()
        target_include_directories(arcticdb_unit_test_compile_options INTERFACE
                ${LIBMONGOCXX_STATIC_INCLUDE_DIRS}
                ${LIBBSONCXX_STATIC_INCLUDE_DIRS}
                ${BITMAGIC_INCLUDE_DIRS}
        )
    endif()
    # Add third_party include directories for test targets (only used for vcpkg builds)
    if(NOT ${ARCTICDB_USING_CONDA})
        target_include_directories(arcticdb_unit_test_compile_options INTERFACE ${THIRD_PARTY_INCLUDE_DIRS})
    endif()
    # In order for the custom formatting to work the ODR must be satisfied and every TU that uses gtest must include
    # the gtest_custom_formatters.hpp https://github.com/google/googletest/issues/1149
    target_compile_options(arcticdb_unit_test_compile_options INTERFACE
            $<$<CXX_COMPILER_ID:MSVC>:/FIutil/test/gtest_custom_formatters.hpp>
            $<$<NOT:$<CXX_COMPILER_ID:MSVC>>:-include util/test/gtest_custom_formatters.hpp>
    )
    target_compile_definitions(arcticdb_unit_test_compile_options INTERFACE
            "ARCTICDB_ENABLE_SEGMENT_PRETTY_PRINT=$<BOOL:${ARCTICDB_ENABLE_SEGMENT_PRETTY_PRINT}>"
    )

    set(arcticdb_test_helper_srcs
            arrow/test/arrow_test_utils.hpp
            arrow/test/arrow_test_utils.cpp
            storage/test/faulty_posix.cpp
            stream/test/stream_test_common.cpp
            util/test/gtest_custom_formatters.cpp
            util/test/segment_generation_utils.hpp
            util/test/segment_generation_utils.cpp
            util/test/test_utils.cpp
    )
    set_pdb_name_per_translation_unit(${arcticdb_test_helper_srcs})
    add_library(arcticdb_test_helpers OBJECT ${arcticdb_test_helper_srcs})
    target_link_libraries(arcticdb_test_helpers
            PRIVATE
            arcticdb_unit_test_compile_options
            ${AWSSDK_LINK_LIBRARIES}
            arcticdb_core_usage
            GTest::gtest
            GTest::gmock
    )

    set(_arcticdb_test_srcs_arrow
            arrow/test/test_arrow_read.cpp
            arrow/test/test_arrow_write.cpp
            arrow/test/test_arrow_write_lifetime.cpp
            arrow/test/test_arrow_write_numeric.cpp
            arrow/test/test_arrow_schema_utils.cpp
    )
    set(_arcticdb_test_srcs_async
            async/test/test_async.cpp
    )
    set(_arcticdb_test_srcs_codec
            codec/test/test_codec.cpp
            codec/test/test_encode_field_collection.cpp
            codec/test/test_segment_header.cpp
            codec/test/test_encoded_field.cpp
    )
    set(_arcticdb_test_srcs_column_store
            column_store/test/test_chunked_buffer.cpp
            column_store/test/ingestion_stress_test.cpp
            column_store/test/test_column.cpp
            column_store/test/test_column_data_random_accessor.cpp
            column_store/test/test_column_reslicer.cpp
            column_store/test/test_index_filtering.cpp
            column_store/test/test_memory_segment.cpp
            column_store/test/test_statistics.cpp
    )
    set(_arcticdb_test_srcs_entity
            entity/test/test_atom_key.cpp
            entity/test/test_field_collection.cpp
            entity/test/test_key_serialization.cpp
            entity/test/test_metrics.cpp
            entity/test/test_ref_key.cpp
            entity/test/test_stream_descriptor.cpp
            entity/test/test_variant_key.cpp
            entity/test/test_tensor.cpp
    )
    set(_arcticdb_test_srcs_log
            log/test/test_log.cpp
    )
    set(_arcticdb_test_srcs_pipeline
            pipeline/test/test_container.hpp
            pipeline/test/test_pipeline.cpp
            pipeline/test/test_index_segment_iterator.cpp
            pipeline/test/test_slicing.cpp
            pipeline/test/test_query.cpp
            pipeline/test/test_frame_allocation.cpp
            pipeline/test/test_rollback.cpp
            pipeline/test/test_value.cpp
            pipeline/test/test_column_stats_build_segment.cpp
            pipeline/test/test_column_stats_data.cpp
            pipeline/test/test_column_stats_dispatch.cpp
            pipeline/test/test_column_stats_dispatch_range_vs_range.cpp
            pipeline/test/test_column_stats_isin.cpp
            pipeline/test/test_column_stats_query_metadata.cpp
            pipeline/test/test_column_stats_string_columns.cpp
    )
    set(_arcticdb_test_srcs_processing
            processing/test/ast_test_helpers.hpp
            processing/test/test_arithmetic_type_promotion.cpp
            processing/test/test_clause.cpp
            processing/test/test_compact_data.cpp
            processing/test/test_component_manager.cpp
            processing/test/test_expression.cpp
            processing/test/test_filter_and_project_sparse.cpp
            processing/test/test_schema_combine.cpp
            processing/test/test_min_max_aggregator_strings.cpp
            processing/test/test_type_promotion.cpp
            processing/test/test_operation_dispatch.cpp
            processing/test/test_modify_schema_aggregator_types.cpp
            processing/test/test_modify_schema_ast_validity.cpp
            processing/test/test_query_planner.cpp
            processing/test/test_modify_schema_basic.cpp
            processing/test/test_parallel_processing.cpp
            processing/test/test_resample.cpp
            processing/test/test_set_membership.cpp
            processing/test/test_signed_unsigned_comparison.cpp
            processing/test/test_type_comparison.cpp
            processing/test/test_unsorted_aggregation.cpp
            processing/test/test_merge_update_common.hpp
            processing/test/test_merge_update.cpp
            processing/test/test_merge_update_insert.cpp
            processing/test/test_merge_update_multi_segment.cpp
            processing/test/test_merge_update_on_and_row_range.cpp
            processing/test/test_structure_by_time_slice.cpp
    )
    set(_arcticdb_test_srcs_storage
            storage/test/common.hpp
            storage/test/test_lmdb_cve.cpp
            storage/test/test_lmdb_flags.cpp
            storage/test/test_local_storages.cpp
            storage/test/test_memory_storage.cpp
            storage/test/test_s3_storage.cpp
            storage/test/test_s3_api.cpp
            storage/test/test_s3_retry_strategy.cpp
            storage/test/test_storage_factory.cpp
            storage/test/test_storage_exceptions.cpp
            storage/test/test_azure_storage.cpp
            storage/test/test_azure_transport.cpp
            storage/test/test_mongo_client.cpp
            storage/test/test_path_validation.cpp
            storage/test/test_storage_operations.cpp
            storage/test/test_storage_utils.cpp
            storage/test/test_file_backed_storage.cpp
    )
    set(_arcticdb_test_srcs_stream
            stream/test/test_aggregator.cpp
            stream/test/test_incompletes.cpp
            stream/test/test_protobuf_mappings.cpp
            stream/test/test_row_builder.cpp
            stream/test/test_segment_aggregator.cpp
            stream/test/test_types.cpp
    )
    set(_arcticdb_test_srcs_util
            util/memory_tracing.hpp
            util/test/random_throw.hpp
            util/test/gtest_custom_formatters.hpp
            util/test/gtest_utils.hpp
            util/test/input_frame_utils.hpp
            util/test/string_stat_test_utils.hpp
            util/test/test_regex.cpp
            util/test/test_bitmagic.cpp
            util/test/test_bitset.cpp
            util/test/test_buffer_pool.cpp
            util/test/test_composite.cpp
            util/test/test_cursor.cpp
            util/test/test_decimal.cpp
            util/test/test_error_code.cpp
            util/test/test_exponential_backoff.cpp
            util/test/test_folly.cpp
            util/test/test_format_date.cpp
            util/test/test_hash.cpp
            util/test/test_id_transformation.cpp
            util/test/test_key_utils.cpp
            util/test/test_lossless_cast.cpp
            util/test/test_ranges_from_future.cpp
            util/test/test_reliable_storage_lock.cpp
            util/test/test_slab_allocator.cpp
            util/test/test_storage_lock.cpp
            util/test/test_string_pool.cpp
            util/test/test_string_stat_encoding.cpp
            util/test/test_string_utils.cpp
            util/test/test_tracing_allocator.cpp
    )
    set(_arcticdb_test_srcs_version
            version/test/version_map_model.hpp
            version/test/version_store_test_common.hpp
            version/test/test_admission_handler.cpp
            version/test/test_append.cpp
            version/test/test_key_block.cpp
            version/test/test_object_sizes.cpp
            version/test/test_sort_index.cpp
            version/test/test_sorting_info_state_machine.cpp
            version/test/test_sparse.cpp
            version/test/test_stream_version_data.cpp
            version/test/test_symbol_list.cpp
            version/test/test_version_map.cpp
            version/test/test_version_map_batch.cpp
            version/test/test_version_store.cpp
    )
    set(_arcticdb_test_srcs_python
            python/test/test_gil_release.cpp
            python/test/test_python_handler_data.cpp
    )

    set(unit_test_srcs
            ${_arcticdb_test_srcs_arrow}
            ${_arcticdb_test_srcs_async}
            ${_arcticdb_test_srcs_codec}
            ${_arcticdb_test_srcs_column_store}
            ${_arcticdb_test_srcs_entity}
            ${_arcticdb_test_srcs_log}
            ${_arcticdb_test_srcs_pipeline}
            ${_arcticdb_test_srcs_processing}
            ${_arcticdb_test_srcs_storage}
            ${_arcticdb_test_srcs_stream}
            ${_arcticdb_test_srcs_util}
            ${_arcticdb_test_srcs_version}
            ${_arcticdb_test_srcs_python}
            util/test/gtest_main.cpp
    )
    set_pdb_name_per_translation_unit(${unit_test_srcs})

    set(EXECUTABLE_PERMS OWNER_WRITE OWNER_READ OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE) # 755

    if (NOT WIN32)
        set(COMMON_PUBLIC_TEST_LIBRARIES
                GTest::gtest
                GTest::gmock
                util # TODO: find out where we lost the transitive link to it
                )
        if(NOT APPLE)
            list(APPEND COMMON_PUBLIC_TEST_LIBRARIES
                    atomic # Otherwise gtest_discover_tests cannot run the test if libatomic is not in a standard location
                )
        endif()

        find_library(Gcov_LIBRARY gcov)
        if (NOT(${Gcov_LIBRARY} EQUAL "Gcov_LIBRARY-NOTFOUND"))
            list(APPEND common_public_test_libraries ${Gcov_LIBRARY})
        endif()
    endif()

    function(arcticdb_configure_unit_test_target target_name requires_python)
        target_sources(${target_name} PRIVATE $<TARGET_OBJECTS:arcticdb_test_helpers>)
        if(ARCTICDB_MIMALLOC_NEW_DELETE)
            target_sources(${target_name} PRIVATE $<TARGET_OBJECTS:arcticdb_mimalloc_override>)
        endif()

        if(requires_python)
            set(_dev_target arcticdb_python_common_dev)
            set(_usage_target arcticdb_python_common_usage)
            set(_core_objects $<TARGET_OBJECTS:arcticdb_core_object> $<TARGET_OBJECTS:arcticdb_python_common>)
            # + pybind11::pybind11 (transitively included) = pybind11::embed, but latter is sometimes not found...
            set(_python_libs Python::Python)
        else()
            set(_dev_target arcticdb_core_dev)
            set(_usage_target arcticdb_core_usage)
            set(_core_objects $<TARGET_OBJECTS:arcticdb_core_object>)
            set(_python_libs)
        endif()

        if(ARCTICDB_DEV_SHARED_LIBS)
            target_link_libraries(${target_name}
                PRIVATE
                    arcticdb_unit_test_compile_options
                PUBLIC
                    ${_dev_target}
                    ${_python_libs}
                    ${COMMON_PUBLIC_TEST_LIBRARIES}
            )
        else()
            target_sources(${target_name} PRIVATE ${_core_objects})
            if(WIN32)
                target_link_libraries(${target_name}
                    PRIVATE
                        arcticdb_unit_test_compile_options
                        ${AWSSDK_LINK_LIBRARIES}
                        GTest::gtest
                        GTest::gmock
                        ${_usage_target}
                )
            else()
                target_link_libraries(${target_name}
                    PRIVATE
                        arcticdb_unit_test_compile_options
                        ${AWSSDK_LINK_LIBRARIES}
                    PUBLIC
                        ${_usage_target}
                        ${_python_libs}
                        ${COMMON_PUBLIC_TEST_LIBRARIES}
                )
            endif()
        endif()

        if(WIN32 AND NOT ARCTICDB_USING_CONDA)
            # gtest_discover_tests runs the exe in order to dynamically list all tests. In case the executable depends on a DLL
            # which is not in PATH gtest_discover_tests will return a cryptic error. The tests depend on a few DLLs one of which
            # is python<version>.dll. On Windows there is no RPATH and in addition to that gtest_discover_tests cannot take/modify
            # environment variables (known issue: https://gitlab.kitware.com/cmake/cmake/-/issues/21453). Thus we are left with two options:
            # 1. Instruct each developer to modify their path variable (gets annoying when different venvs are used)
            # 2. Copy all required DLLs to the folder with the exe
            # Option 2 is used. Although it defeats the purpose of a DLL it works without extra configuration steps
            # The same approach is used for rapidcheck tests
            # An activated conda environment has its DLLs on PATH already, and its Boost package reports DLL paths
            # under Library/lib, where they are not
            add_custom_command(
                TARGET ${target_name} POST_BUILD
                COMMAND ${CMAKE_COMMAND} -E echo "Copy required DLLs: $<TARGET_RUNTIME_DLLS:${target_name}>"
                COMMAND ${CMAKE_COMMAND} -E $<$<NOT:$<BOOL:$<TARGET_RUNTIME_DLLS:${target_name}>>>:true> copy_if_different $<TARGET_RUNTIME_DLLS:${target_name}> $<TARGET_FILE_DIR:${target_name}>
                COMMAND_EXPAND_LISTS
            )
        endif()
    endfunction()

    set(_arcticdb_cpp_test_modules codec entity log util column_store storage stream pipeline processing async)
    set(_arcticdb_py_test_modules arrow version python)
    if(ARCTICDB_SPLIT_CPP_TESTS)
        # Compile each module's tests and gtest mains once into OBJECT libraries shared by
        # test_unit_arcticdb and test_<module>, preventing duplicate compilation and MSVC per-TU PDB races.
        set_pdb_name_per_translation_unit(util/test/gtest_main_cpp.cpp)
        add_library(arcticdb_gtest_main OBJECT util/test/gtest_main.cpp)
        target_link_libraries(arcticdb_gtest_main PRIVATE arcticdb_unit_test_compile_options arcticdb_python_common_usage GTest::gtest GTest::gmock)
        add_library(arcticdb_gtest_main_cpp OBJECT EXCLUDE_FROM_ALL util/test/gtest_main_cpp.cpp)
        target_link_libraries(arcticdb_gtest_main_cpp PRIVATE arcticdb_unit_test_compile_options arcticdb_core_usage GTest::gtest GTest::gmock)

        set(_arcticdb_all_test_objects)
        foreach(_module IN LISTS _arcticdb_cpp_test_modules)
            add_library(arcticdb_test_obj_${_module} OBJECT ${_arcticdb_test_srcs_${_module}})
            target_link_libraries(arcticdb_test_obj_${_module} PRIVATE arcticdb_unit_test_compile_options ${AWSSDK_LINK_LIBRARIES} arcticdb_core_usage GTest::gtest GTest::gmock)
            list(APPEND _arcticdb_all_test_objects $<TARGET_OBJECTS:arcticdb_test_obj_${_module}>)
        endforeach()
        foreach(_module IN LISTS _arcticdb_py_test_modules)
            add_library(arcticdb_test_obj_${_module} OBJECT ${_arcticdb_test_srcs_${_module}})
            target_link_libraries(arcticdb_test_obj_${_module} PRIVATE arcticdb_unit_test_compile_options ${AWSSDK_LINK_LIBRARIES} arcticdb_python_common_usage GTest::gtest GTest::gmock)
            list(APPEND _arcticdb_all_test_objects $<TARGET_OBJECTS:arcticdb_test_obj_${_module}>)
        endforeach()

        if(${ARCTICDB_USE_PCH} OR ARCTICDB_ENABLE_CLANG_STL_PCH)
            if(ARCTICDB_ENABLE_CLANG_STL_PCH)
                message(STATUS "Using Clang STL/third-party precompiled headers for split unit test object libraries")
                set(_arcticdb_test_pch_headers <gtest/gtest.h> <gtest/gtest_prod.h> <gmock/gmock.h> ${ARCTICDB_STL_PCH_HEADERS})
            else()
                message(STATUS "Using precompiled headers for split unit test object libraries")
                set(_arcticdb_test_pch_headers <gtest/gtest.h> <gtest/gtest_prod.h> ${BASE_PCH})
            endif()
            set(_arcticdb_test_pch_cpp_src "${CMAKE_CURRENT_BINARY_DIR}/arcticdb_test_pch_cpp_anchor.cpp")
            set(_arcticdb_test_pch_py_src "${CMAKE_CURRENT_BINARY_DIR}/arcticdb_test_pch_py_anchor.cpp")
            if(NOT EXISTS "${_arcticdb_test_pch_cpp_src}")
                file(WRITE "${_arcticdb_test_pch_cpp_src}" "// Dedicated PCH anchor for pure-C++ split unit tests.\n")
            endif()
            if(NOT EXISTS "${_arcticdb_test_pch_py_src}")
                file(WRITE "${_arcticdb_test_pch_py_src}" "// Dedicated PCH anchor for Python-dependent split unit tests.\n")
            endif()
            add_library(arcticdb_test_pch_cpp OBJECT EXCLUDE_FROM_ALL "${_arcticdb_test_pch_cpp_src}")
            target_link_libraries(arcticdb_test_pch_cpp PRIVATE arcticdb_unit_test_compile_options ${AWSSDK_LINK_LIBRARIES} arcticdb_core_usage GTest::gtest GTest::gmock)
            target_precompile_headers(arcticdb_test_pch_cpp PRIVATE ${_arcticdb_test_pch_headers})

            add_library(arcticdb_test_pch_py OBJECT EXCLUDE_FROM_ALL "${_arcticdb_test_pch_py_src}")
            target_link_libraries(arcticdb_test_pch_py PRIVATE arcticdb_unit_test_compile_options ${AWSSDK_LINK_LIBRARIES} arcticdb_python_common_usage GTest::gtest GTest::gmock)
            target_precompile_headers(arcticdb_test_pch_py PRIVATE ${_arcticdb_test_pch_headers})

            if(ARCTICDB_ENABLE_CLANG_STL_PCH)
                target_compile_options(arcticdb_test_pch_cpp PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
                target_compile_options(arcticdb_test_pch_py PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
            endif()

            foreach(_module IN LISTS _arcticdb_cpp_test_modules)
                target_precompile_headers(arcticdb_test_obj_${_module} REUSE_FROM arcticdb_test_pch_cpp)
                if(ARCTICDB_ENABLE_CLANG_STL_PCH)
                    target_compile_options(arcticdb_test_obj_${_module} PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
                endif()
            endforeach()
            foreach(_module IN LISTS _arcticdb_py_test_modules)
                target_precompile_headers(arcticdb_test_obj_${_module} REUSE_FROM arcticdb_test_pch_py)
                if(ARCTICDB_ENABLE_CLANG_STL_PCH)
                    target_compile_options(arcticdb_test_obj_${_module} PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
                endif()
            endforeach()

            set(_arcticdb_test_pch_cpp_objs $<TARGET_OBJECTS:arcticdb_test_pch_cpp>)
            set(_arcticdb_test_pch_py_objs $<TARGET_OBJECTS:arcticdb_test_pch_py>)
        else()
            set(_arcticdb_test_pch_cpp_objs)
            set(_arcticdb_test_pch_py_objs)
        endif()

        add_executable(test_unit_arcticdb ${_arcticdb_all_test_objects} $<TARGET_OBJECTS:arcticdb_gtest_main> ${_arcticdb_test_pch_cpp_objs} ${_arcticdb_test_pch_py_objs})
        arcticdb_configure_unit_test_target(test_unit_arcticdb TRUE)

        foreach(_module IN LISTS _arcticdb_cpp_test_modules)
            add_executable(test_${_module} EXCLUDE_FROM_ALL $<TARGET_OBJECTS:arcticdb_test_obj_${_module}> $<TARGET_OBJECTS:arcticdb_gtest_main_cpp> ${_arcticdb_test_pch_cpp_objs})
            arcticdb_configure_unit_test_target(test_${_module} FALSE)
        endforeach()
        foreach(_module IN LISTS _arcticdb_py_test_modules)
            add_executable(test_${_module} EXCLUDE_FROM_ALL $<TARGET_OBJECTS:arcticdb_test_obj_${_module}> $<TARGET_OBJECTS:arcticdb_gtest_main> ${_arcticdb_test_pch_py_objs})
            arcticdb_configure_unit_test_target(test_${_module} TRUE)
        endforeach()
    else()
        add_executable(test_unit_arcticdb ${unit_test_srcs})
        arcticdb_configure_unit_test_target(test_unit_arcticdb TRUE)
    endif()

    install(TARGETS test_unit_arcticdb RUNTIME
                DESTINATION .
                PERMISSIONS ${EXECUTABLE_PERMS}
                COMPONENT Tests)

    gtest_discover_tests(test_unit_arcticdb DISCOVERY_MODE PRE_TEST NO_PRETTY_VALUES DISCOVERY_TIMEOUT 60)

    set(benchmark_srcs
            stream/test/stream_test_common.cpp
            arrow/test/arrow_test_utils.hpp
            arrow/test/arrow_test_utils.cpp
            arrow/test/benchmark_arrow_reads.cpp
            arrow/test/benchmark_arrow_writes.cpp
            column_store/test/benchmark_chunked_buffer.cpp
            column_store/test/benchmark_column.cpp
            column_store/test/benchmark_column_reslicer.cpp
            column_store/test/benchmark_memory_segment.cpp
            processing/test/benchmark_binary.cpp
            processing/test/benchmark_clause.cpp
            processing/test/benchmark_common.cpp
            processing/test/benchmark_projection.cpp
            processing/test/benchmark_resample.cpp
            processing/test/benchmark_ternary.cpp
            util/test/benchmark_bitset.cpp
            version/test/benchmark_write.cpp
            version/test/benchmark_symbol_list.cpp
    )
    set_pdb_name_per_translation_unit(${benchmark_srcs})

    add_executable(benchmarks ${benchmark_srcs})

    if(ARCTICDB_DEV_SHARED_LIBS)
        target_link_libraries(benchmarks
                PUBLIC
                arcticdb_core_dev
                benchmark::benchmark
                benchmark::benchmark_main
                ${COMMON_PUBLIC_TEST_LIBRARIES}
                )
    else()
        target_sources(benchmarks PRIVATE $<TARGET_OBJECTS:arcticdb_core_object>)
        target_link_libraries(benchmarks
                PRIVATE
                ${AWSSDK_LINK_LIBRARIES}
                PUBLIC
                arcticdb_core_usage
                benchmark::benchmark
                benchmark::benchmark_main
                ${COMMON_PUBLIC_TEST_LIBRARIES}
                )
    endif()
    # Add third_party include directories for benchmark targets (only used for vcpkg builds)
    if(NOT ${ARCTICDB_USING_CONDA})
        target_include_directories(benchmarks PRIVATE ${THIRD_PARTY_INCLUDE_DIRS})
    endif()

    set(rapidcheck_srcs
            column_store/test/rapidcheck_column_store.cpp
            column_store/test/rapidcheck_chunked_buffer.cpp
            column_store/test/rapidcheck_column.cpp
            column_store/test/rapidcheck_column_data_random_accessor.cpp
            column_store/test/rapidcheck_column_map.cpp
            processing/test/rapidcheck_compact_data.cpp
            processing/test/rapidcheck_resample.cpp
            stream/test/stream_test_common.cpp
            util/test/rapidcheck_bitset.cpp
            util/test/rapidcheck_decimal.cpp
            util/test/rapidcheck_generators.cpp
            util/test/rapidcheck_string_pool.cpp
            util/test/rapidcheck_main.cpp
            util/test/rapidcheck_lru_cache.cpp
            version/test/rapidcheck_version_map.cpp
    )
    set_pdb_name_per_translation_unit(${rapidcheck_srcs})
    add_executable(arcticdb_rapidcheck_tests ${rapidcheck_srcs})

    install(TARGETS arcticdb_rapidcheck_tests RUNTIME
                DESTINATION .
                PERMISSIONS ${EXECUTABLE_PERMS}
                COMPONENT Tests)

    if(ARCTICDB_USING_CONDA)
        set(RAPIDCHECK_ARROW_LIBRARY Arrow::arrow_shared)
    else()
        set(RAPIDCHECK_ARROW_LIBRARY "$<IF:$<BOOL:${ARROW_BUILD_STATIC}>,Arrow::arrow_static,Arrow::arrow_shared>")
    endif()
    set(RAPIDCHECK_PRIVATE_LIBRARIES
        ${AWSSDK_LINK_LIBRARIES}
        ${RAPIDCHECK_ARROW_LIBRARY})

    if(ARCTICDB_DEV_SHARED_LIBS)
        target_link_libraries(arcticdb_rapidcheck_tests
            PUBLIC
                arcticdb_core_dev
                ${COMMON_PUBLIC_TEST_LIBRARIES}
                rapidcheck
                rapidcheck_gtest
            PRIVATE
                ${RAPIDCHECK_ARROW_LIBRARY}
            )
    elseif(WIN32)
        target_sources(arcticdb_rapidcheck_tests PRIVATE $<TARGET_OBJECTS:arcticdb_core_object>)
        target_link_libraries(
            arcticdb_rapidcheck_tests
            PRIVATE
                ${RAPIDCHECK_PRIVATE_LIBRARIES}
                arcticdb_core_usage
                GTest::gtest
                GTest::gmock
                rapidcheck
                rapidcheck_gtest
        )
        # gtest_discover_tests runs the exe in order to dynamically list all tests. In case the executable depends on a DLL
        # which is not in PATH gtest_discover_tests will return a cryptic error. On Windows there is no RPATH and in addition
        # to that gtest_discover_tests cannot take/modify environment variables
        # (known issue: https://gitlab.kitware.com/cmake/cmake/-/issues/21453). Thus we are left with two options:
        # 1. Instruct each developer to modify their path variable (gets annoying when different venvs are used)
        # 2. Copy all required DLLs to the folder with the exe
        # Option 2 is used. Although it defeats the purpose of a DLL it works without extra configuration steps
        # The same approach is used for unit tests
        # An activated conda environment has its DLLs on PATH already, and its Boost package reports DLL paths
        # under Library/lib, where they are not
        if(NOT ARCTICDB_USING_CONDA)
            add_custom_command(
                TARGET arcticdb_rapidcheck_tests POST_BUILD
                COMMAND ${CMAKE_COMMAND} -E echo "Copy required DLLs: $<TARGET_RUNTIME_DLLS:arcticdb_rapidcheck_tests>"
                COMMAND ${CMAKE_COMMAND} -E $<$<NOT:$<BOOL:$<TARGET_RUNTIME_DLLS:arcticdb_rapidcheck_tests>>>:true> copy_if_different $<TARGET_RUNTIME_DLLS:arcticdb_rapidcheck_tests> $<TARGET_FILE_DIR:arcticdb_rapidcheck_tests>
                COMMAND_EXPAND_LISTS
            )
        endif()
        target_compile_options(arcticdb_rapidcheck_tests PRIVATE /FI "util/test/gtest.hpp")
    else()
        target_sources(arcticdb_rapidcheck_tests PRIVATE $<TARGET_OBJECTS:arcticdb_core_object>)
        target_link_libraries(arcticdb_rapidcheck_tests
            PRIVATE
                ${RAPIDCHECK_PRIVATE_LIBRARIES}
            PUBLIC
                arcticdb_core_usage
                ${COMMON_PUBLIC_TEST_LIBRARIES}
                rapidcheck
                rapidcheck_gtest
            )
    endif()

    # Add third_party include directories for rapidcheck test targets (only used for vcpkg builds)
    if(NOT ${ARCTICDB_USING_CONDA})
        target_include_directories(arcticdb_rapidcheck_tests PRIVATE ${THIRD_PARTY_INCLUDE_DIRS})
    endif()
    target_compile_definitions(
            arcticdb_rapidcheck_tests
            PRIVATE
                "ARCTICDB_ENABLE_SEGMENT_PRETTY_PRINT=$<BOOL:${ARCTICDB_ENABLE_SEGMENT_PRETTY_PRINT}>"
    )
    gtest_discover_tests(arcticdb_rapidcheck_tests DISCOVERY_MODE PRE_TEST NO_PRETTY_VALUES DISCOVERY_TIMEOUT 60)
    if(${ARCTICDB_USE_PCH})
        if(NOT ARCTICDB_SPLIT_CPP_TESTS)
            message(STATUS "Using precompiled headers for target test_unit_arcticdb")
            target_precompile_headers(
                test_unit_arcticdb
                PRIVATE
                    # GTest
                    <gtest/gtest.h>
                    <gtest/gtest_prod.h>
                    ${BASE_PCH}
            )
        endif()
        message(STATUS "Using precompiled headers for target arcticdb_rapidcheck_tests")
        target_precompile_headers(
            arcticdb_rapidcheck_tests
            PRIVATE
                <rapidcheck/state.h>
                <rapidcheck.h>
                ${BASE_PCH}
        )
    elseif(ARCTICDB_ENABLE_CLANG_STL_PCH)
        if(NOT ARCTICDB_SPLIT_CPP_TESTS)
            message(STATUS "Using Clang STL/third-party precompiled headers for target test_unit_arcticdb")
            target_precompile_headers(
                test_unit_arcticdb
                PRIVATE
                    <gtest/gtest.h>
                    <gtest/gtest_prod.h>
                    <gmock/gmock.h>
                    ${ARCTICDB_STL_PCH_HEADERS}
            )
            target_compile_options(test_unit_arcticdb PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
        endif()
        message(STATUS "Using Clang STL/third-party precompiled headers for target arcticdb_rapidcheck_tests")
        target_precompile_headers(
            arcticdb_rapidcheck_tests
            PRIVATE
                <rapidcheck/state.h>
                <rapidcheck.h>
                ${ARCTICDB_STL_PCH_HEADERS}
        )
        target_compile_options(arcticdb_rapidcheck_tests PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fno-pch-timestamp>")
    endif()
endif()

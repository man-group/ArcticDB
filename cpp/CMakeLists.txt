cmake_minimum_required(VERSION 3.25)

# Make the `project` command handle the version of the project.
cmake_policy(SET CMP0048 NEW)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
# We do not need any compilers' extensions, so we disable them.
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Must precede project(), which is where the vcpkg toolchain reads VCPKG_MANIFEST_FEATURES
# and VCPKG_MANIFEST_INSTALL.
if(NOT DEFINED VCPKG_MANIFEST_INSTALL
        AND DEFINED ENV{VCPKG_MANIFEST_INSTALL}
        AND NOT "$ENV{VCPKG_MANIFEST_INSTALL}" STREQUAL "")
    set(VCPKG_MANIFEST_INSTALL "$ENV{VCPKG_MANIFEST_INSTALL}" CACHE BOOL "Enable vcpkg manifest installation")
endif()
option(ARCTICDB_ENABLE_PERFORMANCE_SAMPLING "Build with Perfetto instrumented tracing" OFF)
if(ARCTICDB_ENABLE_PERFORMANCE_SAMPLING)
    list(APPEND VCPKG_MANIFEST_FEATURES perfetto)
endif()

set(CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/CMake" ${CMAKE_MODULE_PATH})
project(arcticdb VERSION 0.0.1)

include(${CMAKE_CURRENT_SOURCE_DIR}/CMake/compiler_cache.cmake)
include(${CMAKE_CURRENT_SOURCE_DIR}/CMake/pdb_generation.cmake)

enable_testing()

if(ARCTICDB_ENABLE_PERFORMANCE_SAMPLING)
    add_compile_definitions(ARCTICDB_PERFORMANCE_SAMPLING)
endif()

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(ARCTICDB_MSVC_OMIT_RUNTIME_CHECKS OFF CACHE BOOL "")
set(ARCTICDB_USE_PCH OFF CACHE BOOL "Whether to use precompiled headers")
option(
    ARCTICDB_USE_STL_PCH
    "Use Clang-only STL and third-party precompiled headers (excludes generated *.pb.h and in-tree ArcticDB headers; opt-in — with ccache requires sloppiness=pch_defines,time_macros,include_file_mtime,include_file_ctime and hash_dir=true)"
    OFF
)
if(ARCTICDB_USE_PCH AND ARCTICDB_USE_STL_PCH)
    message(FATAL_ERROR
        "ARCTICDB_USE_PCH and ARCTICDB_USE_STL_PCH are mutually exclusive; enable only one."
    )
endif()
set(ARCTICDB_ENABLE_CLANG_STL_PCH OFF)
if(ARCTICDB_USE_STL_PCH)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang" AND NOT MSVC)
        set(ARCTICDB_ENABLE_CLANG_STL_PCH ON)
        message(STATUS
            "Clang STL/third-party PCH enabled (ARCTICDB_USE_STL_PCH=ON; with ccache ensure "
            "hash_dir=true and sloppiness includes pch_defines,time_macros,include_file_mtime,include_file_ctime)"
        )
    else()
        message(STATUS "ARCTICDB_USE_STL_PCH=ON ignored for non-Clang compiler '${CMAKE_CXX_COMPILER_ID}'")
    endif()
endif()
option(
    ARCTICDB_USING_CONDA
    "Whether ArcticDB's build system relies on conda for resolving its dependencies."
    OFF
)
option(ARCTICDB_USING_ADDRESS_SANITIZER "Enable address sanitizer." OFF)
option(ARCTICDB_USING_THREAD_SANITIZER "Enable thread sanitizer." OFF)
option(ARCTICDB_USING_UB_SANITIZER "Enable undefined behavior sanitizer." OFF)
option(ARCTICDB_LOG_PERFORMANCE "Whether to log performance timings." OFF)
option(ARCTICDB_COUNT_ALLOCATION "Override new and delete to count allocations." OFF)
option(ARCTICDB_USE_MIMALLOC "Use the mimalloc allocator on Windows." ON)
set(ARCTICDB_PYBIND11_INTERNALS_KIND "_arcticdb_mimalloc" CACHE STRING
    "pybind11 PYBIND11_INTERNALS_KIND suffix used when mimalloc is enabled so arcticdb_ext gets isolated pybind11 internals."
)
option(ARCTICDB_KEEP_DEBUG_SYMBOLS "Whether to keep debug symbols in RelWithDebInfo builds." OFF)
option(ARCTICDB_ENABLE_SEGMENT_PRETTY_PRINT "Enables pretty printing of segments. The printing can affect runtime" OFF)
option(
    ARCTICDB_DEV_SHARED_LIBS
    "Link local dev binaries against a shared libarcticdb_core_dev (macOS/Linux dev only, never wheels/release)"
    OFF
)
option(
    ARCTICDB_SPLIT_CPP_TESTS
    "Generate per-module C++ unit test targets (test_codec, test_column_store, ...)"
    OFF
)
if(ARCTICDB_DEV_SHARED_LIBS)
    if(CMAKE_VERSION VERSION_LESS 3.27)
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS requires CMake 3.27 or newer (uses $<COMPILE_ONLY:...>); found ${CMAKE_VERSION}."
        )
    endif()
    if(WIN32)
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS is only supported on macOS and Linux (not Windows)."
        )
    endif()
    if(NOT PROJECT_IS_TOP_LEVEL)
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS is for standalone ArcticDB local development only "
            "and cannot be used when ArcticDB is embedded as a subproject."
        )
    endif()
    if(DEFINED ENV{CIBUILDWHEEL} OR DEFINED ENV{AUDITWHEEL_PLAT} OR DEFINED ENV{CONDA_BUILD})
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS is for local development only and cannot be used during wheel or conda packaging."
        )
    endif()
    if(HIDE_LINKED_SYMBOLS)
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS=ON is incompatible with HIDE_LINKED_SYMBOLS=ON (release symbol hiding). "
            "Pass -DHIDE_LINKED_SYMBOLS=OFF for local dev builds, or disable ARCTICDB_DEV_SHARED_LIBS for release/wheel packaging."
        )
    endif()
    # Relinking libarcticdb_core_dev after an implementation-only .cpp edit does not need to relink
    # downstream dev executables or arcticdb_ext.
    set(CMAKE_LINK_DEPENDS_NO_SHARED ON)
endif()
set(ARCTICDB_PDB_GENERATION_MODE "TARGET" CACHE STRING
    "Whether to generate PDB per translation unit or per target. Possible options are TARGET|TU. Windows only option \
    Generating PDB per TU does not work with PCH it will also force a single-threaded build for MSBuild even if /MP \
    is set. Generating PDB per target does not work with compiler caches."
)
set(ARCTICDB_COMPILER_CACHE "AUTO" CACHE STRING
    "Compiler cache for ArcticDB to use. Can be AUTO|CCACHE|SCCACHE|CUSTOM|OFF. If CCACHE or SCCACHE are provided will \
    try to find the executables on the machine. If CUSTOM is provided ARCTICDB_COMPILER_CACHE_PATH must be set to the \
    path for the custom compiler cache. AUTO will try to find a usable compiler cache (sccache or ccache) and set it \
    only if CMAKE_C(XX)_COMPILER_LAUNCHER is empty. Prefer using this to setting explicitly \
    CMAKE_C(XX)_COMPILER_LAUNCHER to get early exits during configure time if incompatible options are detected."
)
set(ARCTICDB_COMPILER_CACHE_PATH "" CACHE FILEPATH
    "Path to compiler cache executable. In order to use it ARCTICDB_COMPILER_CACHE must be set to CUSTOM"
)
set(_arcticdb_debug_info_mode_default "FULL")
if(DEFINED ENV{ARCTICDB_DEBUG_INFO_MODE} AND NOT "$ENV{ARCTICDB_DEBUG_INFO_MODE}" STREQUAL "")
    set(_arcticdb_debug_info_mode_default "$ENV{ARCTICDB_DEBUG_INFO_MODE}")
endif()
set(ARCTICDB_DEBUG_INFO_MODE "${_arcticdb_debug_info_mode_default}" CACHE STRING
    "Debug info level: FULL (default: -ggdb / MSVC /Zi + Release /DEBUG), LINE_TABLES (-g1 on GCC/Clang; FULL on MSVC), or NONE (-g0 / no MSVC /Zi, per-TU PDB, or Release /DEBUG)."
)
set_property(CACHE ARCTICDB_DEBUG_INFO_MODE PROPERTY STRINGS FULL LINE_TABLES NONE)
string(TOUPPER "${ARCTICDB_DEBUG_INFO_MODE}" ARCTICDB_DEBUG_INFO_MODE)
set(_arcticdb_debug_info_allowed_values "FULL" "LINE_TABLES" "NONE")
if(NOT ARCTICDB_DEBUG_INFO_MODE IN_LIST _arcticdb_debug_info_allowed_values)
    message(FATAL_ERROR
        "Invalid ARCTICDB_DEBUG_INFO_MODE='${ARCTICDB_DEBUG_INFO_MODE}'. Expected one of: FULL, LINE_TABLES, NONE."
    )
endif()

set_arcticdb_compiler_cache()

set(ARCTICDB_SANITIZER_FLAGS)
if(${ARCTICDB_USING_ADDRESS_SANITIZER})
    # Note: -shared-libasan is not needed for sanitizers to work correctly.
    list(APPEND ARCTICDB_SANITIZER_FLAGS "-fsanitize=address")
    link_libraries(atomic)
    message(STATUS "Building ArcticDB with Address Sanitizer")
endif()
if(${ARCTICDB_USING_THREAD_SANITIZER})
    list(APPEND ARCTICDB_SANITIZER_FLAGS "-fsanitize=thread")
    link_libraries(atomic)
    message(STATUS "Building ArcticDB with Thread Sanitizer")
endif()
if(${ARCTICDB_USING_UB_SANITIZER})
    list(APPEND ARCTICDB_SANITIZER_FLAGS "-fsanitize=undefined")
    message(STATUS "Building ArcticDB with UB Sanitizer")
endif()

if(${ARCTICDB_LOG_PERFORMANCE})
    add_compile_definitions(ARCTICDB_LOG_PERFORMANCE)
endif()

if(${ARCTICDB_COUNT_ALLOCATIONS})
    add_compile_definitions(ARCTICDB_COUNT_ALLOCATIONS)
    include(FetchContent)
    FetchContent_Declare(
            cpptrace
            GIT_REPOSITORY https://github.com/jeremy-rifkin/cpptrace.git
            GIT_TAG        v0.7.3
    )
    FetchContent_MakeAvailable(cpptrace)
endif()

# On Windows, mimalloc serves arcticdb::Allocator and the detachable (numpy and Arrow) buffers.
# - Static (/MT) builds link every C++ dependency into arcticdb_ext.pyd, so operator new/delete are routed through
#   mimalloc as well.
# - Conda builds link the C++ dependencies as DLLs on the dynamic CRT (/MD). Objects cross those DLL boundaries, so
#   overriding operator new/delete inside arcticdb_ext alone would free them on the wrong heap. Their mimalloc comes
#   from the cpp/third_party/mimalloc submodule; without it they build without mimalloc.
set(ARCTICDB_MIMALLOC_ENABLED OFF)
set(ARCTICDB_MIMALLOC_NEW_DELETE OFF)
if(ARCTICDB_USE_MIMALLOC AND PROJECT_IS_TOP_LEVEL AND WIN32 AND ARCTICDB_USING_CONDA
        AND NOT EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/third_party/mimalloc/CMakeLists.txt)
    message(WARNING "cpp/third_party/mimalloc is empty, so ArcticDB is built without mimalloc. "
                    "Run `git submodule update --init cpp/third_party/mimalloc` to use it.")
elseif(ARCTICDB_USE_MIMALLOC AND PROJECT_IS_TOP_LEVEL AND WIN32 AND NOT ARCTICDB_COUNT_ALLOCATIONS)
    set(ARCTICDB_MIMALLOC_ENABLED ON)
    add_compile_definitions(ARCTICDB_USE_MIMALLOC)
    if(NOT ARCTICDB_USING_CONDA)
        set(ARCTICDB_MIMALLOC_NEW_DELETE ON)
        add_compile_definitions(ARCTICDB_MIMALLOC_NEW_DELETE)
    endif()
    message(STATUS "Building ArcticDB with mimalloc allocator (operator new/delete: ${ARCTICDB_MIMALLOC_NEW_DELETE})")
endif()

function(_arcticdb_lld_supports_no_index out_var)
    set(${out_var} FALSE PARENT_SCOPE)
    if(NOT LLD_PROGRAM)
        if(ARCTICDB_USING_CONDA)
            if(DEFINED ENV{CONDA_PREFIX} AND NOT "$ENV{CONDA_PREFIX}" STREQUAL "")
                find_program(LLD_PROGRAM NAMES ld.lld lld PATHS "$ENV{CONDA_PREFIX}/bin" NO_DEFAULT_PATH)
            endif()
        else()
            find_program(LLD_PROGRAM NAMES ld.lld lld)
        endif()
    endif()
    if(LLD_PROGRAM)
        execute_process(
            COMMAND "${LLD_PROGRAM}" --version
            OUTPUT_VARIABLE _lld_version_out
            OUTPUT_STRIP_TRAILING_WHITESPACE
            ERROR_QUIET
            RESULT_VARIABLE _lld_version_rc
        )
        # ld.lld added support for index-less thin archives (ar qcST) in LLVM 15.
        if(_lld_version_rc EQUAL 0 AND _lld_version_out MATCHES "LLD ([0-9]+)\\." AND CMAKE_MATCH_1 GREATER_EQUAL 15)
            set(${out_var} TRUE PARENT_SCOPE)
        endif()
    endif()
endfunction()

set(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX FALSE)
if(ARCTICDB_SANITIZER_FLAGS)
    if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
        message(STATUS "Sanitizers enabled: promoting ARCTICDB_DEBUG_INFO_MODE from NONE to LINE_TABLES for symbolized stack traces.")
        set(ARCTICDB_DEBUG_INFO_MODE "LINE_TABLES")
    endif()
    if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "LINE_TABLES")
        set(_arcticdb_sanitizer_debug_flag "-g1")
    else()
        set(_arcticdb_sanitizer_debug_flag "-g")
    endif()
    list(APPEND ARCTICDB_SANITIZER_FLAGS "${_arcticdb_sanitizer_debug_flag};-fno-omit-frame-pointer;-fno-optimize-sibling-calls;")
    if (CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
        add_link_options(-fuse-ld=lld)
        if(PROJECT_IS_TOP_LEVEL)
            _arcticdb_lld_supports_no_index(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX)
        endif()
        # According to clang's docs only LLD can be used for lining https://clang.llvm.org/docs/AddressSanitizer.html#usage
        message(STATUS "Clang compiler detected. Enforcing lld compiler.")
    else()
        message(WARNING "Sanitizers are tested only under Clang compiler and LLD linker.")
    endif()
    # Note: Sanitizer flags are set globally for all targets created after
    add_compile_options("${ARCTICDB_SANITIZER_FLAGS}")
    add_link_options(${ARCTICDB_SANITIZER_FLAGS})
    message(STATUS "Building ArcticDB with sanitizers. Compiler flags: ${ARCTICDB_SANITIZER_FLAGS}")
endif()

if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "FULL")
    set(ARCTICDB_DEBUG_INFO_FLAG "-ggdb")
elseif(ARCTICDB_DEBUG_INFO_MODE STREQUAL "LINE_TABLES")
    set(ARCTICDB_DEBUG_INFO_FLAG "-g1")
else()
    set(ARCTICDB_DEBUG_INFO_FLAG "-g0")
endif()
message(STATUS "ArcticDB debug info mode: ${ARCTICDB_DEBUG_INFO_MODE}")

# Use mold linker if available on Linux, falling back to lld when mold is absent (faster linking than GNU ld).
# Skipped when sanitizers are active (Clang sanitizer builds require lld above).
# Skipped when CMAKE_LINKER_TYPE is set — set that in CMakeUserPresets.json to use your own linker.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT ARCTICDB_SANITIZER_FLAGS AND NOT CMAKE_LINKER_TYPE)
    include(CheckLinkerFlag)
    set(_ARCTICDB_FAST_LINKER_KIND "")
    find_program(MOLD_PROGRAM mold)
    if(MOLD_PROGRAM)
        check_linker_flag(CXX "-fuse-ld=mold" CXX_SUPPORTS_FUSE_LD_MOLD)
        if(CXX_SUPPORTS_FUSE_LD_MOLD)
            add_link_options(-fuse-ld=mold)
            message(STATUS "Using mold linker: ${MOLD_PROGRAM}")
            set(_ARCTICDB_FAST_LINKER_KIND "MOLD")
        else()
            # GCC < 12 doesn't support -fuse-ld=mold but can use mold via a -B shim directory
            # containing an `ld` symlink. mold --help prints "Usage: /real/path/to/mold ..." so
            # we parse that to find the real binary even when MOLD_PROGRAM is a wrapper script.
            execute_process(
                COMMAND "${MOLD_PROGRAM}" --help
                OUTPUT_VARIABLE _MOLD_HELP
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET
            )
            if(_MOLD_HELP MATCHES "Usage: ([^ \n]+)")
                get_filename_component(_MOLD_REAL_BIN_DIR "${CMAKE_MATCH_1}" DIRECTORY)
            else()
                get_filename_component(_MOLD_REAL_BIN_DIR "${MOLD_PROGRAM}" DIRECTORY)
            endif()
            foreach(_MOLD_SHIM_CANDIDATE
                "${_MOLD_REAL_BIN_DIR}/../libexec/mold"
                "${_MOLD_REAL_BIN_DIR}/../lib/mold"
            )
                get_filename_component(_MOLD_SHIM_CANDIDATE "${_MOLD_SHIM_CANDIDATE}" ABSOLUTE)
                if(EXISTS "${_MOLD_SHIM_CANDIDATE}/ld")
                    add_link_options("-B${_MOLD_SHIM_CANDIDATE}")
                    message(STATUS "Using mold linker via -B shim: ${_MOLD_SHIM_CANDIDATE}")
                    set(_ARCTICDB_FAST_LINKER_KIND "MOLD")
                    break()
                endif()
            endforeach()
            if(NOT _ARCTICDB_FAST_LINKER_KIND)
                message(STATUS "Mold linker found but skipped: compiler does not support -fuse-ld=mold and no -B shim found")
            endif()
        endif()
    endif()
    if(NOT _ARCTICDB_FAST_LINKER_KIND)
        if(ARCTICDB_USING_CONDA)
            # Only use lld from the active conda env so we don't pair a host /usr/bin/ld.lld with conda's sysroot GCC.
            if(DEFINED ENV{CONDA_PREFIX} AND NOT "$ENV{CONDA_PREFIX}" STREQUAL "")
                find_program(LLD_PROGRAM NAMES ld.lld lld PATHS "$ENV{CONDA_PREFIX}/bin" NO_DEFAULT_PATH)
            endif()
        else()
            find_program(LLD_PROGRAM NAMES ld.lld lld)
        endif()
        if(LLD_PROGRAM)
            check_linker_flag(CXX "-fuse-ld=lld" CXX_SUPPORTS_FUSE_LD_LLD)
            if(CXX_SUPPORTS_FUSE_LD_LLD)
                add_link_options(-fuse-ld=lld)
                message(STATUS "Using lld linker: ${LLD_PROGRAM}")
                set(_ARCTICDB_FAST_LINKER_KIND "LLD")
            else()
                message(STATUS "lld linker found (${LLD_PROGRAM}) but compiler does not support -fuse-ld=lld; using default linker")
            endif()
        endif()
    endif()
    # add_link_options() is directory-scoped and does not propagate to parent projects embedding ArcticDB.
    if(PROJECT_IS_TOP_LEVEL)
        if(_ARCTICDB_FAST_LINKER_KIND STREQUAL "MOLD")
            set(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX TRUE)
        elseif(_ARCTICDB_FAST_LINKER_KIND STREQUAL "LLD")
            _arcticdb_lld_supports_no_index(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX)
        endif()
    endif()
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT ARCTICDB_THIN_ARCHIVE_SKIP_INDEX)
    string(TOUPPER "${CMAKE_LINKER_TYPE}" _arcticdb_linker_type_upper)
    if(_arcticdb_linker_type_upper STREQUAL "MOLD"
        OR (CMAKE_EXE_LINKER_FLAGS MATCHES "-fuse-ld=mold"
            AND CMAKE_SHARED_LINKER_FLAGS MATCHES "-fuse-ld=mold"
            AND CMAKE_MODULE_LINKER_FLAGS MATCHES "-fuse-ld=mold"))
        set(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX TRUE)
    elseif(_arcticdb_linker_type_upper STREQUAL "LLD"
        OR (CMAKE_EXE_LINKER_FLAGS MATCHES "-fuse-ld=lld"
            AND CMAKE_SHARED_LINKER_FLAGS MATCHES "-fuse-ld=lld"
            AND CMAKE_MODULE_LINKER_FLAGS MATCHES "-fuse-ld=lld"))
        _arcticdb_lld_supports_no_index(ARCTICDB_THIN_ARCHIVE_SKIP_INDEX)
    endif()
endif()

if(${ARCTICDB_USING_CONDA})
    # Required to be able to include headers from glog since glog 0.7
    # See: https://github.com/google/glog/pull/1030
    add_compile_definitions(GLOG_USE_GLOG_EXPORT)

    # Keep macOS lookups (e.g. OpenSSL, LZ4) out of Homebrew, or the extension fails to load on machines without
    # those exact formulae. pkg-config is isolated too, as its HINTS bypass CMAKE_IGNORE_PREFIX_PATH.
    if(CMAKE_SYSTEM_NAME STREQUAL "Darwin" AND DEFINED ENV{CONDA_PREFIX} AND NOT DEFINED ENV{CONDA_BUILD})
        list(PREPEND CMAKE_PREFIX_PATH "$ENV{CONDA_PREFIX}")
        list(APPEND CMAKE_IGNORE_PREFIX_PATH /opt/homebrew)
        set(ENV{PKG_CONFIG_LIBDIR} "$ENV{CONDA_PREFIX}/lib/pkgconfig")
    endif()
endif()

if(WIN32)
    add_compile_definitions(
        NOGDI WIN32_LEAN_AND_MEAN HAVE_SNPRINTF NOMINMAX
        "$<$<CONFIG:Debug>:DEBUG_BUILD>"
    )
    if(${ARCTICDB_USING_CONDA})
        # Some packages on conda-forge would need to be rebuilt for Windows with a patch on their feedstock to perform work
        # which have done been performed upstrem (adding those compile definitions with CMake config or etc.).
        #
        # The maintenance cost of all those patch and the complexity involved to pick the resulting new builds would be
        # much higher that setting those compile definitions here.
        add_compile_definitions(
            # Required to link against zstd.dll
            # See: https://github.com/facebook/zstd/blob/dev/lib/zstd.h#L47-L53
            ZSTD_DLL_IMPORT=1

            # Required to link against lz4.dll
            # See: https://github.com/lz4/lz4/blob/dev/lib/lz4frame.h#L79-L85
            LZ4_DLL_IMPORT=1

            # Required to link against protobuf.dll
            # See: https://github.com/protocolbuffers/protobuf/blob/384fabf35a9b5d1f1502edaf9a139b1f51551a01/cmake/README.md?plain=1#L296-L319
            PROTOBUF_USE_DLLS=1

            # Required to link against fmt.dll
            FMT_SHARED=1

            # Required to link against spdlog.dll
            # See: https://github.com/gabime/spdlog/blob/faa0a7a9c5a3550ed5461fab7d8e31c37fd1a2ef/include/spdlog/common.h#L28-L48
            SPDLOG_COMPILED_LIB=1
            SPDLOG_SHARED_LIB=1
            SPDLOG_HEADER_ONLY=0

            # Indicate that we are building using fmt's external DLL instead of spdlog's internal fmt
            SPDLOG_FMT_EXTERNAL=1

            # Required to link against azure-core.dll
            # See: https://github.com/Azure/azure-sdk-for-cpp/blob/c914c0933fa4835c6618a42bb276d6077423b170/sdk/storage/azure-storage-common/inc/azure/storage/common/dll_import_export.hpp#L19
            AZ_CORE_DLL=1

            # Required to link against azure-identity.dll
            # See: https://github.com/Azure/azure-sdk-for-cpp/blob/bf36db827f5ea1ef2e38953875c6c335b4242b2e/sdk/identity/azure-identity/inc/azure/identity/dll_import_export.hpp
            AZ_IDENTITY_DLL=1

            # Required to link against azure-storage-common.dll
            # See: https://github.com/Azure/azure-sdk-for-cpp/blob/c914c0933fa4835c6618a42bb276d6077423b170/sdk/storage/azure-storage-common/inc/azure/storage/common/dll_import_export.hpp#L19
            AZ_STORAGE_COMMON_DLL=1

            # Required to link against azure-storage-blobs.dll
            # See: https://github.com/Azure/azure-sdk-for-cpp/blob/bf36db827f5ea1ef2e38953875c6c335b4242b2e/sdk/storage/azure-storage-blobs/inc/azure/storage/blobs/dll_import_export.hpp
            AZ_STORAGE_BLOBS_DLL=1
        )
    endif()

    # Equivalent of setting /Zi. We need this because /Z7 has a limit of 4GB per file which we reached. The main issue
    # With /Zi is that it does not work with sccache. It's because /Zi will write the debug symbols of all TUs in a
    # single file, thus the result of the compiler invocation is non-deterministic when /MP is used. For now this is
    # solved by using /Fd to generate .pdb file per TU which are then linked (see arcticdb/CMakeLists.txt). Downside
    # is that linking these files requires a lot of RAM. In case the CI starts OOM-ing we should drop this and give
    # on using sccache.
    if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
        set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT "")
    else()
        set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT ProgramDatabase)
    endif()
    # Guide to MSVC compilation warnings https://learn.microsoft.com/en-us/cpp/error-messages/compiler-warnings/compiler-warnings-c4000-through-c4199?view=msvc-170
    add_compile_options(
        /DWIN32 /D_WINDOWS /GR /EHsc /bigobj /wd4244 /wd4267
    )

    if(${ARCTICDB_USING_CONDA})
        # Conda builds use dynamic linkage
        add_compile_options(
            "$<$<CONFIG:Debug>:/MDd>"
            "$<$<CONFIG:Release>:/MD;/Ox>"
        )
    else()
        # PyPI builds use static linkage
        add_compile_options(
            "$<$<CONFIG:Debug>:/Od;/MTd>"
            "$<$<CONFIG:Release>:/MT;/Ox>"
        )
    endif()

    if(${ARCTICDB_MSVC_OMIT_RUNTIME_CHECKS})
        message(STATUS "Removing MSVC runtime checks")
        foreach(flag_var CMAKE_CXX_FLAGS CMAKE_CXX_FLAGS_DEBUG CMAKE_CXX_FLAGS_RELEASE CMAKE_CXX_FLAGS_MINSIZEREL CMAKE_CXX_FLAGS_RELWITHDEBINFO)
            STRING (REGEX REPLACE "/RTC[^ ]*" "" ${flag_var} "${${flag_var}}")
        endforeach()
    endif()
else()
    if(${ARCTICDB_USING_CONDA})
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wextra")
    else()
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra")
    endif()
    set(CMAKE_CXX_FLAGS_DEBUG "${ARCTICDB_DEBUG_INFO_FLAG}")
    if(DEFINED ENV{ARCTICDB_CODE_COVERAGE_BUILD})
        set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} --coverage -g -O0")
    endif()
    set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
    set(CMAKE_CXX_FLAGS_RELWITHDEBINFO "-O3 ${ARCTICDB_DEBUG_INFO_FLAG}")
endif()

if(DEFINED ENV{CMAKE_BUILD_TYPE})
    message(STATUS "Setting CMAKE_BUILD_TYPE to $ENV{CMAKE_BUILD_TYPE}")
    set(CMAKE_BUILD_TYPE $ENV{CMAKE_BUILD_TYPE})
endif()

if(NOT CMAKE_BUILD_TYPE)
    message(STATUS "Setting CMAKE_BUILD_TYPE to Release")
    set(CMAKE_BUILD_TYPE Release)
endif()

if(ARCTICDB_DEV_SHARED_LIBS)
    if(CMAKE_CONFIGURATION_TYPES)
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS=ON is only supported with single-config generators in Debug mode "
            "(multi-config generator '${CMAKE_GENERATOR}' is not allowed)."
        )
    endif()
    string(TOLOWER "${CMAKE_BUILD_TYPE}" _arcticdb_build_type_lower)
    if(NOT _arcticdb_build_type_lower STREQUAL "debug")
        message(FATAL_ERROR
            "ARCTICDB_DEV_SHARED_LIBS=ON is for local Debug development builds only "
            "(CMAKE_BUILD_TYPE='${CMAKE_BUILD_TYPE}' is not allowed; disable ARCTICDB_DEV_SHARED_LIBS for non-Debug/release/wheel builds)."
        )
    endif()
endif()


set(FIND_LIBRARY_USE_LIB64_PATHS ON)
include(PythonUtils) # Must be called before Pybind (third_party) to override its finding mechanism

add_subdirectory(third_party)
add_subdirectory(proto)


python_utils_dump_vars_if_enabled("After Pybind")
python_utils_check_include_dirs("accepted by pybind")
python_utils_check_version_is_as_expected()

# proto files are generated there so it's necessary to include them
# Note: These will be added to targets via target_include_directories in arcticdb/CMakeLists.txt

# Add `third_party` include directories (only used for vcpkg builds) so that headers can
# be included without a compile-time check on `ARCTICDB_USING_CONDA` in the source files.
# Note: These will be added to targets via target_include_directories in arcticdb/CMakeLists.txt

add_subdirectory(arcticdb)

# arcticdb_core_static is used by other projects so we expose the headers via `arcticdb/.../abc.hpp`.
# We plan to introduce a new target that exposes only a "public" subset of headers from this project
# soon instead, as exposing all headers is fragile for consumers.
target_include_directories(arcticdb_core_static PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>"
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>"
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/proto/arcticc/pb2/proto/>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)

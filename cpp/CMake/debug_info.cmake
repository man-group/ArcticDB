set(_arcticdb_truthy_values "ON" "1" "TRUE" "YES")
set(_arcticdb_falsy_values "OFF" "0" "FALSE" "NO")
set(_arcticdb_bool_allowed_values ${_arcticdb_truthy_values} ${_arcticdb_falsy_values})

set(_arcticdb_debug_info_mode_env "")
set(_arcticdb_debug_info_mode_default "FULL")
if(DEFINED ENV{ARCTICDB_DEBUG_INFO_MODE} AND NOT "$ENV{ARCTICDB_DEBUG_INFO_MODE}" STREQUAL "")
    string(TOUPPER "$ENV{ARCTICDB_DEBUG_INFO_MODE}" _arcticdb_debug_info_mode_env)
    set(_arcticdb_debug_info_mode_default "${_arcticdb_debug_info_mode_env}")
endif()
set(ARCTICDB_DEBUG_INFO_MODE "${_arcticdb_debug_info_mode_default}" CACHE STRING
    "Debug info level: FULL (default: -ggdb / MSVC /Zi + Release /DEBUG), LINE_TABLES (-g1 on GCC/Clang; FULL on MSVC), or NONE (-g0 / no MSVC /Zi, per-TU PDB, or Release /DEBUG)."
)
string(TOUPPER "${ARCTICDB_DEBUG_INFO_MODE}" ARCTICDB_DEBUG_INFO_MODE)
set(_arcticdb_debug_info_allowed_values "FULL" "LINE_TABLES" "NONE")
if(NOT ARCTICDB_DEBUG_INFO_MODE IN_LIST _arcticdb_debug_info_allowed_values)
    message(FATAL_ERROR
        "Invalid ARCTICDB_DEBUG_INFO_MODE='${ARCTICDB_DEBUG_INFO_MODE}'. Expected one of: FULL, LINE_TABLES, NONE."
    )
endif()
if(NOT _arcticdb_debug_info_mode_env STREQUAL "" AND NOT _arcticdb_debug_info_mode_env STREQUAL "${ARCTICDB_DEBUG_INFO_MODE}")
    message(WARNING
        "ENV{ARCTICDB_DEBUG_INFO_MODE}='${_arcticdb_debug_info_mode_env}' differs from cached/configured ARCTICDB_DEBUG_INFO_MODE='${ARCTICDB_DEBUG_INFO_MODE}'; pass -DARCTICDB_DEBUG_INFO_MODE=... to override."
    )
endif()

set(ARCTICDB_CODE_COVERAGE_ENABLED OFF)
if(DEFINED ENV{ARCTICDB_CODE_COVERAGE_BUILD})
    string(TOUPPER "$ENV{ARCTICDB_CODE_COVERAGE_BUILD}" _arcticdb_coverage_env_upper)
    if(_arcticdb_coverage_env_upper IN_LIST _arcticdb_truthy_values)
        set(ARCTICDB_CODE_COVERAGE_ENABLED ON)
    endif()
endif()
if(ARCTICDB_CODE_COVERAGE_ENABLED AND NOT ARCTICDB_DEBUG_INFO_MODE STREQUAL "FULL")
    message(STATUS
        "Code coverage build enabled: promoting ARCTICDB_DEBUG_INFO_MODE from ${ARCTICDB_DEBUG_INFO_MODE} to FULL so debug flags do not override --coverage -g."
    )
    set(ARCTICDB_DEBUG_INFO_MODE "FULL")
endif()

if((ARCTICDB_USING_ADDRESS_SANITIZER OR ARCTICDB_USING_THREAD_SANITIZER OR ARCTICDB_USING_UB_SANITIZER)
        AND ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
    message(STATUS "Sanitizers enabled: promoting ARCTICDB_DEBUG_INFO_MODE from NONE to LINE_TABLES for symbolized stack traces.")
    set(ARCTICDB_DEBUG_INFO_MODE "LINE_TABLES")
endif()

if(NOT CMAKE_SCRIPT_MODE_FILE)
    set(ARCTICDB_DEBUG_INFO_MODE "${ARCTICDB_DEBUG_INFO_MODE}" CACHE STRING
        "Debug info level: FULL (default: -ggdb / MSVC /Zi + Release /DEBUG), LINE_TABLES (-g1 on GCC/Clang; FULL on MSVC), or NONE (-g0 / no MSVC /Zi, per-TU PDB, or Release /DEBUG)."
        FORCE
    )
    set_property(CACHE ARCTICDB_DEBUG_INFO_MODE PROPERTY STRINGS FULL LINE_TABLES NONE)
endif()

if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "FULL")
    set(ARCTICDB_DEBUG_INFO_FLAG "-ggdb")
    set(ARCTICDB_SANITIZER_DEBUG_FLAG "-g")
elseif(ARCTICDB_DEBUG_INFO_MODE STREQUAL "LINE_TABLES")
    set(ARCTICDB_DEBUG_INFO_FLAG "-g1")
    set(ARCTICDB_SANITIZER_DEBUG_FLAG "-g1")
else()
    set(ARCTICDB_DEBUG_INFO_FLAG "-g0")
    set(ARCTICDB_SANITIZER_DEBUG_FLAG "-g0")
endif()

if(ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
    set(_archive_debug_symbols_default "OFF")
else()
    set(_archive_debug_symbols_default "ON")
endif()
if(DEFINED ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS} AND NOT "$ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}" STREQUAL "")
    set(_archive_debug_symbols_default "$ENV{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}")
endif()
set(ARCTICDB_ARCHIVE_DEBUG_SYMBOLS "${_archive_debug_symbols_default}" CACHE STRING
    "Archive unstripped arcticdb_ext.gz debug symbols before stripping on Linux RelWithDebInfo builds (ON/OFF)"
)
string(TOUPPER "${ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}" _archive_debug_symbols_upper)
if(NOT _archive_debug_symbols_upper IN_LIST _arcticdb_bool_allowed_values)
    message(FATAL_ERROR
        "Invalid ARCTICDB_ARCHIVE_DEBUG_SYMBOLS='${ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}'. Expected one of: ON, OFF, 1, 0, TRUE, FALSE, YES, NO."
    )
endif()
if(_archive_debug_symbols_upper IN_LIST _arcticdb_truthy_values)
    set(ARCTICDB_ARCHIVE_DEBUG_SYMBOLS ON)
else()
    set(ARCTICDB_ARCHIVE_DEBUG_SYMBOLS OFF)
endif()
if(NOT CMAKE_SCRIPT_MODE_FILE)
    set(ARCTICDB_ARCHIVE_DEBUG_SYMBOLS "${ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}" CACHE STRING
        "Archive unstripped arcticdb_ext.gz debug symbols before stripping on Linux RelWithDebInfo builds (ON/OFF)"
        FORCE
    )
endif()

message(STATUS "ArcticDB debug info mode: ${ARCTICDB_DEBUG_INFO_MODE} (archive debug symbols: ${ARCTICDB_ARCHIVE_DEBUG_SYMBOLS})")

if(NOT ${ARCTICDB_USING_CONDA})
    add_subdirectory(pybind11)
    add_subdirectory(recycle)
    add_subdirectory(semimap EXCLUDE_FROM_ALL)
    add_subdirectory(msgpack-c)
    add_subdirectory(Remotery)
    add_subdirectory(entt)
endif()

# lmdbcxx is built unconditionally: it applies CVE-2019-16224..16228 security
# patches that were never upstreamed to the OpenLDAP LMDB project and therefore
# are absent from the conda-forge lmdb package even at 0.9.35.
# The resulting 'lmdb' STATIC target is linked on both vcpkg and conda paths.
add_subdirectory(lmdbcxx)

# conda-forge's mimalloc is a DLL whose redirect module replaces malloc for the whole process. Conda builds compile a
# static copy instead, used only through arcticdb_ext's explicit mi_* calls.
if(ARCTICDB_MIMALLOC_ENABLED AND ARCTICDB_USING_CONDA)
    set(MI_OVERRIDE OFF CACHE BOOL "" FORCE)
    set(MI_BUILD_SHARED OFF CACHE BOOL "" FORCE)
    set(MI_BUILD_OBJECT OFF CACHE BOOL "" FORCE)
    set(MI_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    block()
        # /Zi would write every mimalloc object's debug info to one .pdb, which breaks parallel and sccache builds
        if(NOT ARCTICDB_DEBUG_INFO_MODE STREQUAL "NONE")
            set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT Embedded)
        endif()
        add_subdirectory(mimalloc EXCLUDE_FROM_ALL)
    endblock()
endif()

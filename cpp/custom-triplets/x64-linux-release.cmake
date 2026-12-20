# Release-only overlay triplet for Linux x64.
# Identical to stock triplets/x64-linux.cmake with VCPKG_BUILD_TYPE=release so Release/RelWithDebInfo
# builds skip compiling and archiving unused debug/lib libraries.
set(VCPKG_TARGET_ARCHITECTURE x64)
set(VCPKG_CRT_LINKAGE dynamic)
set(VCPKG_LIBRARY_LINKAGE static)

set(VCPKG_CMAKE_SYSTEM_NAME Linux)
set(VCPKG_BUILD_TYPE release)

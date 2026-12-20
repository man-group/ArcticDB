# Release-only overlay triplet for macOS arm64.
# Identical to arm64-osx-15.cmake with VCPKG_BUILD_TYPE=release so Release/RelWithDebInfo
# builds skip compiling and archiving unused debug/lib libraries.
set(VCPKG_TARGET_ARCHITECTURE arm64)
set(VCPKG_CRT_LINKAGE dynamic)
set(VCPKG_LIBRARY_LINKAGE static)

set(VCPKG_CMAKE_SYSTEM_NAME Darwin)
set(VCPKG_OSX_ARCHITECTURES arm64)
set(VCPKG_OSX_DEPLOYMENT_TARGET "15.0")
set(VCPKG_BUILD_TYPE release)

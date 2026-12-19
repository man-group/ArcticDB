#!/bin/bash

_prep_cpp_build() {
    local script_dir
    script_dir="$(realpath "$(dirname "${BASH_SOURCE[0]}")")"

    pushd "${script_dir}/../cpp" || return 1

    case "$(uname -a)" in
    *Microsoft*|MINGW*)
        if [[ "${VCPKG_CACHE_HIT:-}" != "true" ]]; then
            if [[ -n "${VCPKG_INSTALLATION_ROOT:-}" && -e "$VCPKG_INSTALLATION_ROOT" ]]; then
                git -C vcpkg fetch "file://${VCPKG_INSTALLATION_ROOT}"
            elif [[ -n "${VCPKG_INSTALLATION_ROOT:-}" && -e "/host${VCPKG_INSTALLATION_ROOT}" ]]; then
                git -C vcpkg fetch "file:///host${VCPKG_INSTALLATION_ROOT}"
            else
                git -C vcpkg fetch origin master
            fi
        fi

        if [[ -n "${GITHUB_ACTION:-}" ]]; then
            # Keep Windows build directory on fast D: NVMe (configured via ARCTICDB_BUILD_DIR).
            if [[ "${MSYSTEM:-}" != MINGW* ]]; then
                echo "Must run $0 with git/MINGW bash" >&2
            elif [[ -e out || -L out ]]; then
                echo "out directory cannot exist at this point" >&2
            else
                mkdir -p "${ARCTICDB_BUILD_DIR:?environment variable is not set}"
                MSYS=winsymlinks:nativestrict ln -s "$ARCTICDB_BUILD_DIR" out
            fi
        fi

        mkdir -p out
        if [[ "${VCPKG_CACHE_HIT:-}" != "true" ]]; then
            mkdir -p vcpkg/buildtrees
            mkdir -p "${ARCTICDB_VCPKG_PACKAGES_DIR:?env variable ARCTICDB_VCPKG_PACKAGES_DIR is not set}"
            if [[ -L vcpkg/packages && ! -e vcpkg/packages ]]; then
                rm -f vcpkg/packages
            fi
            if [[ ! -e vcpkg/packages && ! -L vcpkg/packages ]]; then
                MSYS=winsymlinks:nativestrict ln -s "$ARCTICDB_VCPKG_PACKAGES_DIR" vcpkg/packages
            fi
        fi
        ;;
    *)
        if [[ -n "${ARCTICDB_BUILD_DIR:-}" ]]; then
            local norm_build_dir="$ARCTICDB_BUILD_DIR"
            while [[ "$norm_build_dir" == */ ]]; do
                norm_build_dir="${norm_build_dir%/}"
            done
            if [[ "$ARCTICDB_BUILD_DIR" != /* || -z "$norm_build_dir" || "$ARCTICDB_BUILD_DIR" == *".."* ]]; then
                echo "ARCTICDB_BUILD_DIR must be a safe non-root absolute path: '${ARCTICDB_BUILD_DIR}'" >&2
                popd || true
                return 1
            fi
            local build_dir="$norm_build_dir"
            if [[ "${CIBUILDWHEEL:-}" == "1" ]]; then
                build_dir="/host${build_dir}"
                if [[ "$build_dir" == "/host" || "$build_dir" == "/" ]]; then
                    echo "Refusing to clean unsafe build_dir: '${build_dir}'" >&2
                    popd || true
                    return 1
                fi
                rm -rf "${build_dir:?}"/* || true
            fi
            [[ -d "$build_dir" ]] || mkdir -p "$build_dir"
            [[ ! -e out && ! -L out ]] || rm -rf out
            ln -s "$build_dir" out
        fi
        ;;
    esac

    popd || return 1
}

_prep_cpp_build

#!/bin/bash
# 跨平台构建脚本：
#   - Windows (MSYS2 / UCRT64, Git Bash)：使用 /ucrt64/bin 下的 gcc/g++/ninja
#   - Linux / WSL：使用系统自带的 gcc/g++/ninja
set -e

cd "$(dirname "$0")"

CMAKE_ARGS=()
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*)
        export PATH="/ucrt64/bin:$PATH"
        CMAKE_ARGS+=(
            -G Ninja
            -DCMAKE_C_COMPILER=/ucrt64/bin/gcc.exe
            -DCMAKE_CXX_COMPILER=/ucrt64/bin/g++.exe
            -DCMAKE_MAKE_PROGRAM=/ucrt64/bin/ninja.exe
        )
        ;;
    *)
        # Linux / WSL：让 CMake 用 PATH 里的 cc/c++/ninja
        CMAKE_ARGS+=(-G Ninja)
        ;;
esac

rm -rf build
mkdir -p build
cd build

cmake .. "${CMAKE_ARGS[@]}"

ninja

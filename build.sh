#!/bin/bash
set -e

export PATH="/ucrt64/bin:$PATH"

cd /f/code/Tinykv
rm -rf build
mkdir -p build
cd build

cmake .. -G Ninja \
    -DCMAKE_C_COMPILER=/ucrt64/bin/gcc.exe \
    -DCMAKE_CXX_COMPILER=/ucrt64/bin/g++.exe \
    -DCMAKE_MAKE_PROGRAM=/ucrt64/bin/ninja.exe

ninja

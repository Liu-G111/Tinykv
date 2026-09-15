@echo off
set PATH=F:\msys64\ucrt64\bin;F:\msys64\usr\bin;F:\msys64\bin;%PATH%
set HOME=C:\tmp
cd /d F:\code\Tinykv
if exist build rmdir /s /q build
mkdir build
cd build
cmake .. -G Ninja -DCMAKE_C_COMPILER=gcc -DCMAKE_CXX_COMPILER=g++
echo CMAKE EXIT: %errorlevel%
if %errorlevel% neq 0 goto :eof
ninja
echo NINJA EXIT: %errorlevel%

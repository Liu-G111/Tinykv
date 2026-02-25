
cmake_minimum_required(VERSION 3.10)

project(tinykv)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 查找依赖
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

find_package(PkgConfig REQUIRED)
pkg_check_modules(MYSQL REQUIRED mysqlclient)

# 配置可执行文件输出路径
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)

# 配置共享库输出路径
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/lib)

# 添加 include 目录
include_directories(${PROJECT_SOURCE_DIR}/include)

# 查找所有源文件
file(GLOB_RECURSE TINYKV_SOURCES
    ${PROJECT_SOURCE_DIR}/src/*.cpp
)

# 创建主库（共享库）
add_library(tinykv SHARED ${TINYKV_SOURCES})

# 设置库的公共头文件
target_include_directories(tinykv PUBLIC
    ${PROJECT_SOURCE_DIR}/include
)

# 链接依赖库
target_include_directories(tinykv PRIVATE ${MYSQL_INCLUDE_DIRS})
target_link_libraries(tinykv Threads::Threads ${MYSQL_LIBRARIES} OpenSSL::SSL OpenSSL::Crypto)
target_compile_options(tinykv PRIVATE ${MYSQL_CFLAGS_OTHER})

add_subdirectory(example)

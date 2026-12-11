
cmake_minimum_required(VERSION 3.10)

project(tinykv)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/lib)

include_directories(${PROJECT_SOURCE_DIR}/include)

file(GLOB_RECURSE TINYKV_SOURCES
    ${PROJECT_SOURCE_DIR}/src/*.cpp
)

add_library(tinykv SHARED ${TINYKV_SOURCES})

target_include_directories(tinykv PUBLIC
    ${PROJECT_SOURCE_DIR}/include
)

if(WIN32 OR MINGW OR MSYS)
    find_path(MYSQL_INCLUDE_DIR mysql.h
        PATHS
            ${CMAKE_CURRENT_SOURCE_DIR}/../msys64/ucrt64/include/mariadb
            ${CMAKE_CURRENT_SOURCE_DIR}/../msys64/ucrt64/include/mysql
            /ucrt64/include/mariadb
            /ucrt64/include/mysql
    )
    find_library(MYSQL_LIBRARY
        NAMES mariadb mysqlclient libmariadb
        PATHS
            ${CMAKE_CURRENT_SOURCE_DIR}/../msys64/ucrt64/lib
            /ucrt64/lib
    )
    if(MYSQL_INCLUDE_DIR AND MYSQL_LIBRARY)
        message(STATUS "Found MySQL/MariaDB: ${MYSQL_LIBRARY}")
        message(STATUS "MySQL include dir: ${MYSQL_INCLUDE_DIR}")
        target_include_directories(tinykv PRIVATE ${MYSQL_INCLUDE_DIR})
        target_link_libraries(tinykv Threads::Threads ${MYSQL_LIBRARY} OpenSSL::SSL OpenSSL::Crypto ws2_32)
    else()
        message(WARNING "MySQL/MariaDB not found, building without replication support")
        target_link_libraries(tinykv Threads::Threads OpenSSL::SSL OpenSSL::Crypto ws2_32)
    endif()
else()
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(MYSQL REQUIRED mysqlclient)
    target_include_directories(tinykv PRIVATE ${MYSQL_INCLUDE_DIRS})
    target_link_libraries(tinykv Threads::Threads ${MYSQL_LIBRARIES} OpenSSL::SSL OpenSSL::Crypto)
    target_compile_options(tinykv PRIVATE ${MYSQL_CFLAGS_OTHER})
endif()

add_subdirectory(example)

enable_testing()
add_subdirectory(tests)

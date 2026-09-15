
set(CMAKE_BUILD_TYPE "Debug")

set(CMAKE_CXX_FLAGS_DEBUG "$ENV{CXXFLAGS} -O0 -Wall -g -ggdb")
set(CMAKE_C_FLAGS_DEBUG "$ENV{CFLAGS} -O0 -Wall -g -ggdb")

add_executable(lsmtest LSMTreeTest.cpp)
target_link_libraries(lsmtest PRIVATE tinykv)

add_executable(server server_main.cpp)
target_link_libraries(server PRIVATE tinykv)

add_executable(client client_main.cpp)
target_link_libraries(client PRIVATE tinykv)

if(WIN32)
    target_link_libraries(server PRIVATE ws2_32)
    target_link_libraries(client PRIVATE ws2_32)
endif()

add_executable(test_sstable_lifecycle test_sstable_lifecycle.cpp)
target_link_libraries(test_sstable_lifecycle PRIVATE tinykv)
add_test(NAME sstable_lifecycle COMMAND test_sstable_lifecycle)

add_executable(test_memtable_rotation test_memtable_rotation.cpp)
target_link_libraries(test_memtable_rotation PRIVATE tinykv)
add_test(NAME memtable_rotation COMMAND test_memtable_rotation)

add_executable(test_sequence_recovery test_sequence_recovery.cpp)
target_link_libraries(test_sequence_recovery PRIVATE tinykv)
add_test(NAME sequence_recovery COMMAND test_sequence_recovery)

add_executable(test_wal_api test_wal_api.cpp)
target_link_libraries(test_wal_api PRIVATE tinykv)
add_test(NAME wal_api COMMAND test_wal_api)

add_executable(test_wal_retention test_wal_retention.cpp)
target_link_libraries(test_wal_retention PRIVATE tinykv)
add_test(NAME wal_retention COMMAND test_wal_retention)

add_executable(test_snapshot_capture test_snapshot_capture.cpp)
target_link_libraries(test_snapshot_capture PRIVATE tinykv)
add_test(NAME snapshot_capture COMMAND test_snapshot_capture)

add_executable(test_snapshot_materialize test_snapshot_materialize.cpp)
target_link_libraries(test_snapshot_materialize PRIVATE tinykv)
add_test(NAME snapshot_materialize COMMAND test_snapshot_materialize)

add_executable(test_sendall test_sendall.cpp)
target_link_libraries(test_sendall PRIVATE tinykv)
if(WIN32)
    target_link_libraries(test_sendall PRIVATE ws2_32)
endif()
add_test(NAME sendall COMMAND test_sendall)

add_executable(test_protocol test_protocol.cpp)
target_link_libraries(test_protocol PRIVATE tinykv)
add_test(NAME protocol COMMAND test_protocol)

add_executable(test_slave_load test_slave_load.cpp)
target_link_libraries(test_slave_load PRIVATE tinykv)
add_test(NAME slave_load COMMAND test_slave_load)

add_executable(test_readonly test_readonly.cpp)
target_link_libraries(test_readonly PRIVATE tinykv)
add_test(NAME readonly COMMAND test_readonly)










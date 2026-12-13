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










add_executable(e2e_replication e2e_replication.cpp)
target_link_libraries(e2e_replication PRIVATE tinykv)
if(WIN32)
    target_link_libraries(e2e_replication PRIVATE ws2_32)
endif()
add_test(NAME e2e_replication COMMAND e2e_replication)
set_tests_properties(e2e_replication PROPERTIES TIMEOUT 120)

add_executable(test_snapshot_nonblocking test_snapshot_nonblocking.cpp)
target_link_libraries(test_snapshot_nonblocking PRIVATE tinykv)
add_test(NAME snapshot_nonblocking COMMAND test_snapshot_nonblocking)

add_executable(test_compaction_nonblocking test_compaction_nonblocking.cpp)
target_link_libraries(test_compaction_nonblocking PRIVATE tinykv)
add_test(NAME compaction_nonblocking COMMAND test_compaction_nonblocking)
set_tests_properties(compaction_nonblocking PROPERTIES TIMEOUT 300)

add_executable(test_rotation_shared test_rotation_shared.cpp)
target_link_libraries(test_rotation_shared PRIVATE tinykv)
add_test(NAME rotation_shared COMMAND test_rotation_shared)
set_tests_properties(rotation_shared PROPERTIES TIMEOUT 120)

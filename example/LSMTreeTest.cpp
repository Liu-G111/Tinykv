#include <iostream>
#include <string>
#include <vector>
#include <cassert>
#include "core/LSMtree.hpp"
#include "utils/parseConfig.hpp"    

core::LSMTreeConfig tconfig;

void parsetest(){
    Utils::parseConfig config("/home/pengbenchi/tinykv/lsmConfig.conf");
    std::cout << "config_map_: " << std::endl;
    auto config_map = config.getAllConfigs();
    for (const auto &pair : config_map)
    {
        std::cout << pair.first << ": " << pair.second << std::endl;
    }
    config.config(tconfig);
}

void TestPutGet() {
    std::cout << "Testing Put/Get..." << std::endl;
    
    // 创建LSM树实例
    core::LSMtree lsm(tconfig);

    // 测试基本的Put和Get操作
    assert(lsm.Put("key1", "value1"));
    assert(lsm.Put("key2", "value2"));
    assert(lsm.Put("key3", "value3"));
    
    auto value1 = lsm.Get("key1");
    assert(value1.has_value());
    assert(value1.value() == "value1");
    
    auto value2 = lsm.Get("key2");
    assert(value2.has_value());
    assert(value2.value() == "value2");
    
    auto value3 = lsm.Get("key3");
    assert(value3.has_value());
    assert(value3.value() == "value3");
    
    // 测试不存在的键
    auto value4 = lsm.Get("key4");
    assert(!value4.has_value());
    
    std::cout << "Put/Get test passed!" << std::endl;
}

void TestDelete() {
    std::cout << "Testing Delete..." << std::endl;

    core::LSMtree lsm(tconfig);

    // 测试删除操作
    assert(lsm.Put("delete_key", "delete_value"));
    auto value = lsm.Get("delete_key");
    assert(value.has_value());
    assert(value.value() == "delete_value");
    
    assert(lsm.Remove("delete_key"));
    value = lsm.Get("delete_key");
    assert(!value.has_value());
    
    std::cout << "Delete test passed!" << std::endl;
}

void TestScan() {
    std::cout << "Testing Scan..." << std::endl;

    core::LSMtree lsm(tconfig);

    // 插入一系列有序键
    for (int i = 0; i < 10; ++i) {
        std::string key = "key" + std::to_string(i);
        std::string value = "value" + std::to_string(i);
        assert(lsm.Put(key, value));
    }
    
    // 测试范围扫描
    auto results = lsm.Scan("", "");
    // assert(results.size() == 6);
    
    // 验证扫描结果
    for (int i = 0; i < results.size(); ++i) {
        std::string expected_key = "key" + std::to_string(i);
        std::string expected_value = "value" + std::to_string(i);
        std::cerr << "key: " << results[i].first << ", value: " << results[i].second << std::endl;
        assert(results[i].first == expected_key);
        assert(results[i].second == expected_value);
    }
    
    std::cout << "Scan test passed!" << std::endl;
}

void TestUpdate() {
    std::cout << "Testing Update..." << std::endl;

    core::LSMtree lsm(tconfig);

    // 测试更新操作
    assert(lsm.Put("update_key", "old_value"));
    auto value = lsm.Get("update_key");
    assert(value.has_value());
    assert(value.value() == "old_value");
    
    // 更新值
    assert(lsm.Put("update_key", "new_value"));
    value = lsm.Get("update_key");
    assert(value.has_value());
    assert(value.value() == "new_value");
    
    std::cout << "Update test passed!" << std::endl;
}

void TestFlushCompaction() {
    std::cout << "Testing Flush and Compaction..." << std::endl;
    
    // 创建LSM树实例，设置为4个层级（Level 0, 1, 2）
    core::LSMtree lsm(tconfig);
    
    // 插入更大量的数据，确保Level 1达到压缩阈值（10MB）
    for (int i = 0; i < 100000; ++i) {
        std::string key = "flush_key" + std::to_string(i);
        std::string value = "flush_value" + std::to_string(i);
        assert(lsm.Put(key, value));
    }
    
    // 手动触发压缩
    lsm.trigger_compaction();
    
    // 增加等待时间，确保压缩有足够时间完成
    std::this_thread::sleep_for(std::chrono::seconds(3));
    
    // 再次手动触发压缩，确保Level 1到Level 2的压缩有机会执行
    lsm.trigger_compaction();
    
    // 再次等待
    std::this_thread::sleep_for(std::chrono::seconds(2));
    
    // 验证数据仍然可访问
    std::string key = "flush_key0";
    auto value = lsm.Get(key);
    assert(value.has_value());

    std::cout << "Flush and Compaction test passed!" << std::endl;
}

int main() {
    std::cout << "Running LSM Tree Tests..." << std::endl;
    
    parsetest();
    TestPutGet();
    TestDelete();
    TestScan();
    TestUpdate();
    TestFlushCompaction();
    
    std::cout << "All tests passed!" << std::endl;
    
    return 0;
}

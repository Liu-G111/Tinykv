#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <algorithm>

int main() {
    auto dir = test::temp_dir("snapshot_capture");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 64;   // 用大 value 触发一次刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("flushed", "v0"));
    CHECK(lsm.Put("filler", std::string(128, 'x')));
    lsm.trigger_flush();
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));

    CHECK(lsm.Put("pending", "v1"));
    auto cap = lsm.BeginSnapshot();
    CHECK(cap.has_value());
    CHECK(cap->sequence == lsm.next_sequence());
    CHECK(!cap->tables.empty());
    CHECK(std::any_of(cap->memtable_entries.begin(), cap->memtable_entries.end(),
                      [](const core::Entry &e) { return e.key == "pending"; }));

    auto table_path = cap->tables.front().table->file_path();
    CHECK(std::filesystem::exists(table_path));

    // 捕获后写请求不能阻塞
    CHECK(lsm.Put("after", "v2"));
    CHECK(std::none_of(cap->memtable_entries.begin(), cap->memtable_entries.end(),
                       [](const core::Entry &e) { return e.key == "after"; }));

    cap.reset();   // 释放 pin 和文件引用
    CHECK(std::filesystem::exists(table_path));

    test::remove_dir(dir);
    std::cout << "snapshot_capture OK" << std::endl;
    return 0;
}

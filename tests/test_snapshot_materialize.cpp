#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <fstream>

int main() {
    auto dir = test::temp_dir("snapshot_materialize");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 64;   // 用大 value 触发一次刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("k", "old"));
    CHECK(lsm.Put("filler", std::string(128, 'x')));
    lsm.trigger_flush();
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));
    CHECK(lsm.Put("k", "new"));   // 未刷盘，dump 必须去重并保留 new

    auto snap = test::temp_dir("snapshot_dir");
    uint64_t before = lsm.next_sequence();
    CHECK(lsm.CreateSnapshot(snap));

    uint64_t seq = 0;
    CHECK(lsm.ReadSnapshotSequence(snap, &seq));
    CHECK(seq == before);

    int sst_count = 0;
    std::filesystem::path dump_path;
    for (auto &entry : std::filesystem::recursive_directory_iterator(snap)) {
        if (entry.path().extension() == ".sst") {
            ++sst_count;
            if (entry.path().string().find("snapshot_mem") != std::string::npos) {
                dump_path = entry.path();
            }
        }
    }
    CHECK(sst_count >= 2);
    CHECK(!dump_path.empty());

    core::SSTable dump(dump_path.string());
    CHECK(dump.load());
    auto v = dump.get("k");
    CHECK(v.has_value() && *v == "new");
    auto all = dump.scan("", "", true);
    int k_count = 0;
    for (const auto &e : all) if (e.key == "k") ++k_count;
    CHECK(k_count == 1);   // dump 已按 key 去重

    test::remove_dir(snap);
    test::remove_dir(dir);
    std::cout << "snapshot_materialize OK" << std::endl;
    return 0;
}

#include "test_util.hpp"
#include "core/LSMtree.hpp"

int main() {
    auto src_dir = test::temp_dir("slave_load_src");
    core::LSMTreeConfig src_cfg;
    src_cfg.data_dir = src_dir;
    src_cfg.memtable_max_size = 64;
    core::LSMtree src(src_cfg);
    CHECK(src.Put("a", "1"));
    CHECK(src.Put("b", "2"));
    CHECK(src.Put("filler", std::string(128, 'x')));
    src.trigger_flush();
    CHECK(test::wait_until([&] { return src.get_statistics().level_tables[0] >= 1; }));
    CHECK(src.Put("c", "3"));

    auto snap = test::temp_dir("slave_load_snap");
    CHECK(src.CreateSnapshot(snap));

    auto dst_dir = test::temp_dir("slave_load_dst");
    core::LSMTreeConfig dst_cfg;
    dst_cfg.data_dir = dst_dir;
    core::LSMtree dst(dst_cfg);
    CHECK(dst.Put("old", "data"));

    uint64_t seq = 0;
    CHECK(dst.LoadSnapshot(snap, &seq));
    CHECK(seq == src.next_sequence());
    CHECK(dst.next_sequence() == seq);
    CHECK(dst.GetWAL()->entry_count() == 0);
    CHECK(dst.Get("a").has_value() && *dst.Get("a") == "1");
    CHECK(dst.Get("c").has_value() && *dst.Get("c") == "3");
    CHECK(!dst.Get("old").has_value());
    CHECK(dst.Put("after", "load"));   // 后台线程已重启

    core::WALEntry e(core::WALEntry::Type::PUT, "replicated", "v", 42);
    CHECK(dst.ApplyReplicatedEntry(e));
    CHECK(dst.next_sequence() == 43);
    auto entries = dst.GetWAL()->GetEntriesFromSequence(42);
    CHECK(!entries.empty() && entries.back().timestamp == 42);

    test::remove_dir(src_dir);
    test::remove_dir(dst_dir);
    test::remove_dir(snap);
    std::cout << "slave_load OK" << std::endl;
    return 0;
}

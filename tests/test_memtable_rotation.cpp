#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include "core/Memtable.hpp"

int main() {
    core::MemTableManager mgr(1 << 20);
    CHECK(mgr.Put("k", "old", 0));
    auto r1 = mgr.switch_memtable();
    CHECK(r1.entries.size() == 1);
    CHECK(mgr.Put("k", "new", 1));
    auto r2 = mgr.switch_memtable();
    CHECK(r1.id != r2.id);
    CHECK(mgr.immutable_memtable_count() == 2);

    auto v = mgr.Get("k");
    CHECK(v.has_value() && *v == "new");

    mgr.remove_immutable_memtable(r1.id);
    CHECK(mgr.immutable_memtable_count() == 1);
    mgr.remove_immutable_memtable(r2.id);
    CHECK(mgr.immutable_memtable_count() == 0);
    CHECK(!mgr.has_immutable());

    core::LSMTreeConfig cfg;
    cfg.data_dir = test::temp_dir("memtable_rotation");
    cfg.memtable_max_size = 1;   // 每次 Put 都触发刷盘
    {
        core::LSMtree lsm(cfg);
        for (int i = 0; i < 20; ++i) {
            CHECK(lsm.Put("key" + std::to_string(i), "value" + std::to_string(i)));
        }
        lsm.trigger_flush();
        CHECK(test::wait_until([&] {
            auto s = lsm.get_statistics();
            return s.immutable_memtables == 0 &&
                   (s.level_tables[0] + s.level_tables[1] > 0);
        }));
        CHECK(lsm.Get("key0").has_value());
        CHECK(*lsm.Get("key0") == "value0");
    }
    test::remove_dir(cfg.data_dir);
    std::cout << "memtable_rotation OK" << std::endl;
    return 0;
}

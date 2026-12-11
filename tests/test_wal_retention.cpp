#include "test_util.hpp"
#include "core/LSMtree.hpp"

int main() {
    auto dir = test::temp_dir("wal_retention");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 1;   // 每次 Put 都触发刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("k1", "v1"));
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));

    uint64_t pin_seq = lsm.GetWAL()->last_sequence() + 1;
    uint64_t pin = lsm.PinWAL(pin_seq);

    CHECK(lsm.Put("k2", "v2"));   // 可能尚未落盘
    CHECK(!lsm.TryTruncateWAL()); // 未落盘，不能截断

    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 2; }));
    CHECK(!lsm.TryTruncateWAL()); // 已落盘，但 pin 还需要

    lsm.UnpinWAL(pin);
    CHECK(lsm.TryTruncateWAL());
    CHECK(lsm.GetWAL()->entry_count() == 0);

    uint64_t pin2 = lsm.PinWAL(0);
    lsm.UpdateWALPin(pin2, lsm.GetWAL()->last_sequence() + 1);
    lsm.UnpinWAL(pin2);
    CHECK(lsm.TryTruncateWAL());

    test::remove_dir(dir);
    std::cout << "wal_retention OK" << std::endl;
    return 0;
}

#include "test_util.hpp"
#include "core/LSMtree.hpp"

static void write_sst(const std::string &path, const std::string &value, uint64_t ts) {
    std::filesystem::create_directories(std::filesystem::path(path).parent_path());
    std::vector<core::Entry> entries{core::Entry("k", value, ts, false)};
    auto table = core::SSTable::Create_from_MemTable(path, entries, 0);
    CHECK(table != nullptr);
    table->set_owned(false);   // 文件由测试管理，不能在 shared_ptr 析构时删除
    table.reset();
}

int main() {
    auto dir = test::temp_dir("sequence_recovery");
    std::filesystem::create_directories(dir + "/level0");
    {
        auto table = core::SSTable::Create_from_MemTable(
            dir + "/level0/1.sst", {core::Entry("existing", "v", 5, false)}, 0);
        CHECK(table != nullptr);
        table->set_owned(false);
    }
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    {
        core::LSMtree lsm(cfg);
        CHECK(lsm.Put("new", "v"));
        auto entries = lsm.GetWAL()->GetEntriesFromSequence(0);
        CHECK(!entries.empty());
        CHECK(entries.back().timestamp == 6);   // 已有表 max ts=5；错误实现会复用 5
        CHECK(lsm.next_sequence() == 7);
    }

    auto order_dir = test::temp_dir("file_order");
    write_sst(order_dir + "/level0/100.sst", "v100", 100);
    write_sst(order_dir + "/level0/10.sst", "v10", 10);
    write_sst(order_dir + "/level0/9.sst", "v9", 9);
    core::LSMTreeConfig order_cfg;
    order_cfg.data_dir = order_dir;
    {
        core::LSMtree lsm(order_cfg);
        auto v = lsm.Get("k");
        CHECK(v.has_value() && *v == "v100");
    }

    test::remove_dir(dir);
    test::remove_dir(order_dir);
    std::cout << "sequence_recovery OK" << std::endl;
    return 0;
}

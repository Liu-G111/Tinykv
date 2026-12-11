#include "test_util.hpp"
#include "core/SSTable.hpp"

int main() {
    auto dir = test::temp_dir("sstable_lifecycle");
    std::filesystem::create_directories(dir + "/level0");
    auto path = dir + "/level0/1.sst";
    std::vector<core::Entry> entries{core::Entry("k", "v", 1, false)};
    auto table = core::SSTable::Create_from_MemTable(path, entries, 0);
    CHECK(table != nullptr);
    CHECK(std::filesystem::exists(path));

    core::SSTableManager mgr(0, 1 << 20);
    mgr.add_sstable(table);
    auto keep = table;
    mgr.remove_sstable(table);
    table.reset();
    CHECK(std::filesystem::exists(path));   // keep 仍引用

    auto snapshot = mgr.snapshot_tables();
    CHECK(snapshot.empty());

    keep.reset();
    CHECK(!std::filesystem::exists(path));  // 最后一个引用释放

    auto path2 = dir + "/level0/2.sst";
    auto table2 = core::SSTable::Create_from_MemTable(path2, entries, 0);
    auto keep2 = table2;
    mgr.add_sstable(table2);
    table2.reset();
    CHECK(std::filesystem::exists(path2));
    mgr.clear();
    CHECK(std::filesystem::exists(path2));  // keep2 仍引用
    keep2.reset();
    CHECK(!std::filesystem::exists(path2));

    test::remove_dir(dir);
    std::cout << "sstable_lifecycle OK" << std::endl;
    return 0;
}

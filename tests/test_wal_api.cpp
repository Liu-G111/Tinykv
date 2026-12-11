#include "test_util.hpp"
#include "core/WriteAheadLog.hpp"
#include <atomic>

int main() {
    auto dir = test::temp_dir("wal_api");
    core::WriteAheadLog wal(dir + "/wal.log");
    CHECK(wal.append_put("a", "1", 0));
    CHECK(wal.append_put("b", "2", 1));
    CHECK(wal.append_put("c", "3", 2));
    CHECK(wal.last_sequence() == 2);
    CHECK(wal.entry_count() == 3);

    auto entries = wal.GetEntriesFromSequence(1);
    CHECK(entries.size() == 2);
    CHECK(entries[0].timestamp == 1);
    CHECK(entries[1].timestamp == 2);

    std::atomic<bool> stop{false};
    std::thread reader([&] {
        while (!stop.load()) {
            auto all = wal.GetEntriesFromSequence(0);
            for (const auto &e : all) {
                CHECK(!e.key.empty());
            }
        }
    });
    for (uint64_t i = 3; i < 503; ++i) {
        CHECK(wal.append_put("k" + std::to_string(i), "v", i));
    }
    stop.store(true);
    reader.join();
    CHECK(wal.entry_count() == 503);

    CHECK(wal.TryClear());
    CHECK(wal.entry_count() == 0);
    CHECK(wal.append_put("d", "4", 1000));
    wal.reset();
    CHECK(wal.entry_count() == 0);
    CHECK(wal.file_size() == 0);

    test::remove_dir(dir);
    std::cout << "wal_api OK" << std::endl;
    return 0;
}

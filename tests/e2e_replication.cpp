// 端到端复制测试：首次全量快照 → 增量 WAL → 从库重启后再次快照 → 从库只读
#include "test_util.hpp"
#include "platform.hpp"

#include "server/server.hpp"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <string>
#include <vector>

namespace
{
    // ---- 最小 RESP 客户端 ----

    struct Reply
    {
        char type = 0;
        std::string str;
        std::vector<std::string> arr;
        bool is_null = false;
    };

    class RespClient
    {
    public:
        ~RespClient() { Close(); }

        bool Connect(const std::string &host, uint16_t port)
        {
            Close();
            fd_ = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
            if (fd_ == -1)
            {
                return false;
            }

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1)
            {
                Close();
                return false;
            }
            if (connect(TK_SOCK(fd_), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == -1)
            {
                Close();
                return false;
            }
            tk_set_recv_timeout(fd_, 5000);
            buf_.clear();
            return true;
        }

        void Close()
        {
            if (fd_ != -1)
            {
                tk_close_fd(fd_);
                fd_ = -1;
            }
        }

        bool Send(const std::vector<std::string> &args)
        {
            std::string frame = "*" + std::to_string(args.size()) + "\r\n";
            for (const auto &arg : args)
            {
                frame += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
            }
            return core::send_all_fd(fd_, frame);
        }

        bool ReadReply(Reply &reply)
        {
            std::string line;
            if (!ReadLine(line) || line.empty())
            {
                return false;
            }

            reply = Reply{};
            reply.type = line[0];
            const std::string rest = line.substr(1);

            switch (line[0])
            {
            case '+':
            case '-':
            case ':':
                reply.str = rest;
                return true;
            case '$':
            {
                const int len = std::stoi(rest);
                if (len < 0)
                {
                    reply.is_null = true;
                    return true;
                }
                std::string data;
                if (!ReadBytes(static_cast<size_t>(len) + 2, data))
                {
                    return false;
                }
                reply.str = data.substr(0, static_cast<size_t>(len));
                return true;
            }
            case '*':
            {
                const int count = std::stoi(rest);
                if (count < 0)
                {
                    reply.is_null = true;
                    return true;
                }
                reply.arr.reserve(static_cast<size_t>(count));
                for (int i = 0; i < count; ++i)
                {
                    Reply child;
                    if (!ReadReply(child))
                    {
                        return false;
                    }
                    reply.arr.push_back(child.str);
                }
                return true;
            }
            default:
                return false;
            }
        }

        // 一条命令一轮往返
        bool Command(const std::vector<std::string> &args, Reply &reply)
        {
            return Send(args) && ReadReply(reply);
        }

    private:
        bool Fill()
        {
            char buffer[8192];
            ssize_t n = recv(TK_SOCK(fd_), buffer, sizeof(buffer), 0);
            if (n <= 0)
            {
                return false;
            }
            buf_.append(buffer, static_cast<size_t>(n));
            return true;
        }

        bool ReadLine(std::string &line)
        {
            while (true)
            {
                const size_t pos = buf_.find("\r\n");
                if (pos != std::string::npos)
                {
                    line = buf_.substr(0, pos);
                    buf_.erase(0, pos + 2);
                    return true;
                }
                if (!Fill())
                {
                    return false;
                }
            }
        }

        bool ReadBytes(size_t count, std::string &out)
        {
            while (buf_.size() < count)
            {
                if (!Fill())
                {
                    return false;
                }
            }
            out.assign(buf_, 0, count);
            buf_.erase(0, count);
            return true;
        }

        int fd_ = -1;
        std::string buf_;
    };

    // ---- 配置文件 ----

    void write_config(const std::string &path, const std::string &data_dir, int port,
                      const std::string &role, int master_port)
    {
        std::ofstream out(path, std::ios::trunc);
        CHECK(out.is_open());
        out << "memtable_max_size=1024\n"
            << "level0_max_tables=4\n"
            << "level_base_size=262144\n"
            << "level_multiplier=4\n"
            << "max_levels=3\n"
            << "data_dir=" << data_dir << "\n"
            << "enable_wal=true\n"
            << "block_size=4096\n"
            << "write_buffer_size=262144\n"
            << "sstable_size_limit=262144\n"
            << "sub_reactor_count=2\n"
            << "port=" << port << "\n"
            << "node_role=" << role << "\n"
            << "master_address=127.0.0.1\n"
            << "master_port=" << master_port << "\n"
            << "replica_timeout=5000\n"
            << "heartbeat_interval=200\n"
            << "replica_factor=3\n";
        out.close();
    }

    // 从库上可见的 key 数量（逐个 GET，避免超大数组响应）
    int count_visible(RespClient &client, int expected)
    {
        int visible = 0;
        for (int i = 0; i < expected; ++i)
        {
            Reply reply;
            if (!client.Command({"GET", "k" + std::to_string(i)}, reply))
            {
                return -1;
            }
            if (reply.type == '$' && !reply.is_null)
            {
                ++visible;
            }
        }
        return visible;
    }
} // namespace

int main()
{
    tk_socket_init();

    const auto base = test::temp_dir("e2e_replication");
    const auto master_dir = base + "/master_data";
    const auto slave_dir = base + "/slave_data";
    const auto master_conf = base + "/master.conf";
    const auto slave_conf = base + "/slave.conf";
    const auto slave_conf2 = base + "/slave2.conf";

    write_config(master_conf, master_dir, 17069, "master", 17069);
    write_config(slave_conf, slave_dir, 17070, "slave", 17069);
    write_config(slave_conf2, slave_dir, 17071, "slave", 17069);

    {
        Tinykv_Server master(master_conf.c_str());
        CHECK(master.Initialize());
        master.Start();

        std::this_thread::sleep_for(std::chrono::milliseconds(300));

        Tinykv_Server slave(slave_conf.c_str());
        CHECK(slave.Initialize());
        slave.Start();

        RespClient master_client;
        CHECK(test::wait_until([&] { return master_client.Connect("127.0.0.1", 17069); },
                               std::chrono::seconds(5)));

        RespClient slave_client;
        CHECK(test::wait_until([&] { return slave_client.Connect("127.0.0.1", 17070); },
                               std::chrono::seconds(5)));

        // 1. 写入 200 个 key
        for (int i = 0; i < 200; ++i)
        {
            Reply reply;
            CHECK(master_client.Command({"SET", "k" + std::to_string(i), "v" + std::to_string(i)}, reply));
            CHECK(reply.type == '+');
        }

        // 2. 从库应该通过快照 + 增量追平
        CHECK(test::wait_until([&] { return count_visible(slave_client, 200) == 200; },
                               std::chrono::seconds(20)));

        // 3. 再写 50 个，增量同步
        for (int i = 200; i < 250; ++i)
        {
            Reply reply;
            CHECK(master_client.Command({"SET", "k" + std::to_string(i), "v" + std::to_string(i)}, reply));
        }
        CHECK(test::wait_until([&] { return count_visible(slave_client, 250) == 250; },
                               std::chrono::seconds(20)));

        // 4. 从库停止；主库继续写 50 个
        slave_client.Close();
        slave.Stop();

        for (int i = 250; i < 300; ++i)
        {
            Reply reply;
            CHECK(master_client.Command({"SET", "k" + std::to_string(i), "v" + std::to_string(i)}, reply));
            CHECK(reply.type == '+');
        }

        // 5. 从库用同一数据目录、新端口重启：应该重新请求快照并追平
        Tinykv_Server slave2(slave_conf2.c_str());
        CHECK(slave2.Initialize());
        slave2.Start();

        RespClient slave_client2;
        CHECK(test::wait_until([&] { return slave_client2.Connect("127.0.0.1", 17071); },
                               std::chrono::seconds(5)));

        CHECK(test::wait_until([&] { return count_visible(slave_client2, 300) == 300; },
                               std::chrono::seconds(30)));

        // 6. 从库只读
        Reply reply;
        CHECK(slave_client2.Command({"SET", "k0", "hacked"}, reply));
        CHECK(reply.type == '-');
        CHECK(reply.str.rfind("READONLY", 0) == 0);

        // 只读被拒后数据不能被本地写改掉
        CHECK(slave_client2.Command({"GET", "k0"}, reply));
        CHECK(reply.type == '$' && reply.str == "v0");

        // 7. 主库写入仍然正常
        CHECK(master_client.Command({"SET", "after_restart", "ok"}, reply));
        CHECK(reply.type == '+');

        slave_client2.Close();
        slave2.Stop();
        master_client.Close();
        master.Stop();

        // 正常结束后不应残留快照临时目录
        std::error_code ec;
        CHECK(!std::filesystem::exists(master_dir + "/snapshots", ec) ||
              std::filesystem::is_empty(master_dir + "/snapshots", ec));
        CHECK(!std::filesystem::exists(slave_dir + "/snapshots", ec) ||
              std::filesystem::is_empty(slave_dir + "/snapshots", ec));
    }

    test::remove_dir(base);
    tk_socket_cleanup();
    std::cout << "e2e_replication OK" << std::endl;
    return 0;
}

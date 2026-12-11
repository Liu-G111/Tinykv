#include "test_util.hpp"
#include "protocol/commondParse.hpp"
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"

int main() {
    auto dir = test::temp_dir("readonly");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    auto lsm = std::make_shared<core::LSMtree>(cfg);
    core::ReplicationConfig rc;
    rc.node_role = "slave";
    auto rm = std::make_shared<core::ReplicationManager>(rc, lsm);
    CommandProcessor cp(lsm, rm);

    std::string set_req = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    std::string resp;
    CHECK(cp.ProcessRequest(set_req, resp));
    CHECK(resp.rfind("-READONLY", 0) == 0);

    std::string get_req = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
    resp.clear();
    CHECK(cp.ProcessRequest(get_req, resp));
    CHECK(resp.rfind("$-1", 0) == 0);

    test::remove_dir(dir);
    std::cout << "readonly OK" << std::endl;
    return 0;
}

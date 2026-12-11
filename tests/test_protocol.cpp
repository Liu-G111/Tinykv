#include "test_util.hpp"
#include "protocol/Response.hpp"
#include "protocol/commondParse.hpp"
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"

int main() {
    protocol::Response r;
    r.SetStatus(protocol::ResponseStatus::OK);
    r.SetMessage("OK");
    r.SetSilent(true);
    CHECK(r.ToRESP().empty());

    auto dir = test::temp_dir("protocol");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    auto lsm = std::make_shared<core::LSMtree>(cfg);
    core::ReplicationConfig rc;
    rc.node_role = "master";
    auto rm = std::make_shared<core::ReplicationManager>(rc, lsm);
    CommandProcessor cp(lsm, rm);

    std::string req = "*1\r\n$12\r\nSNAPSHOT_ACK\r\n";
    std::string resp;
    CHECK(cp.ProcessRequest(req, resp));
    CHECK(resp.empty());

    test::remove_dir(dir);
    std::cout << "protocol OK" << std::endl;
    return 0;
}

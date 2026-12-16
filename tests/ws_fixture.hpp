#pragma once
#include "fixtures.hpp"
#include <boost/json.hpp>

namespace ws_fixture {
using namespace dt;
struct Mock : Transport {
    Market m{Venue::okx_spot};
    int reads{};
    std::int64_t instrument = 3;
    explicit Mock(Venue v = Venue::okx_spot) : m(v) {}
    Reply send(const Request& r) override {
        if (r.method != "GET") throw std::runtime_error("unexpected mock write");
        ++reads;
        if (r.path == m.rules_path()) {
            auto root = boost::json::parse(fixtures::rules[fixtures::idx(m.venue)]);
            root.at("data").at(0).as_object()["instIdCode"] = instrument;
            return {200, boost::json::serialize(root)};
        }
        if (r.path == m.time_path())
            return {200, R"({"code":"0","data":[{"ts":")" + std::to_string(now_ms()) + R"("}]})"};
        if (r.path == "/api/v5/account/balance")
            return {200, R"({"code":"0","data":[{"details":[]}]})"};
        if (r.path == "/api/v5/account/config")
            return {200, R"({"code":"0","data":[{"posMode":"net_mode","acctLv":"2"}]})"};
        throw std::runtime_error("unexpected REST access");
    }
};

inline std::string subscribe(const Market& m) {
    return R"({"event":"subscribe","arg":{"channel":"orders","instId":")" + m.symbol +
           R"(","instType":")" + (m.traits().perpetual ? "SWAP" : "SPOT") + R"("}})";
}

inline std::vector<std::string> seed(Gateway& gateway, unsigned n) {
    std::vector<std::string> result;
    for (unsigned i=0; i<n; ++i) {
        auto id = std::to_string(i);
        result.push_back("dt" + std::string(24-id.size(),'0') + id);
        gateway.orders().apply({result.back(),Side::buy,unit,unit},{State::live,0});
    }
    return result;
}

inline std::string row(std::string_view id, std::string_view code = "0") {
    return R"({"clOrdId":")" + std::string(id) + R"(","ordId":"321","sCode":")" +
           std::string(code) + R"(","sMsg":""})";
}

inline std::string single_reply(const std::string& id) {
    return R"({"id":"c)" + id + R"(","op":"cancel-order","code":"0","inTime":"123","outTime":"153","data":[)" +
           row(id) + "]}";
}

inline std::string batch_reply(std::string request, std::span<const std::string_view> ids) {
    auto msg = R"({"id":")" + request + R"(","op":"batch-cancel-orders","code":"0","inTime":"123","outTime":"153","data":[)";
    for (auto it=ids.rbegin(); it!=ids.rend(); ++it) {
        if (it!=ids.rbegin()) msg += ',';
        msg += row(*it);
    }
    return msg + "]}";
}
} // namespace ws_fixture

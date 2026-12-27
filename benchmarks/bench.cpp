#include "fixtures/fixtures.hpp"
#include "dualtrade/depth.hpp"
#include "dualtrade/ws_orders.hpp"

#include <algorithm>
#include <iostream>
#include <vector>

namespace {
using namespace fixtures;
using namespace std::chrono;
template<class F>
void measure(std::string_view op, Venue v, F operation) {
    constexpr size_t rounds = 100000;
    std::vector<std::int64_t> latency(rounds);
    std::uint64_t checksum = 0;
    for (int i = 0; i < 5000; ++i) checksum += operation();
    auto start = Clock::now();
    for (auto& t : latency) {
        auto before = Clock::now();
        checksum += operation();
        t = duration_cast<nanoseconds>(Clock::now() - before).count();
    }
    auto elapsed = duration<double>(Clock::now() - start).count();
    std::sort(latency.begin(), latency.end());
    std::cout << name(v) << " " << op << " n=" << rounds << " p50_ns=" << latency[rounds/2]
              << " p99_ns=" << latency[rounds*99/100] << " ops_s=" << std::uint64_t(rounds/elapsed)
              << " checksum=" << checksum << '\n';
}
}
int main() {
    for (Venue v : fixture_venues) {
        Market m(v);
        auto data = frames[idx(v)];
        auto r = filters(v);
        auto o = sample_order(m, r, quote(v));
        o.id = id;
        measure("parse", v, [&] { return parse_frame(m, data)->bid; });
        measure("parse+risk+sign", v, [&] {
            auto q = parse_frame(m, data).value();
            check_order(m, o, r, q);
            auto req = sign(m, keys, Action::place, o, now_ms());
            return req.body.size() + req.path.size() + req.headers.size();
        });
        if (!okx(v)) continue;
        r.inst_id_code = swap(v) ? 2021032601102993 : 3;
        WsOrderCodec codec(m, r);
        WsFrame frame;
        measure("parse+risk+ws_encode", v, [&] {
            auto q = parse_frame(m, data).value();
            check_order(m, o, r, q);
            codec.encode(frame, Action::place, o, now_ms());
            return frame.size();
        });
        auto prefix = R"({"arg":{"channel":"books","instId":")" + m.symbol + R"("},"action":")";
        auto snapshot = prefix + R"(snapshot","data":[{"seqId":1,"prevSeqId":-1,"ts":"1797244458008","bids":[)";
        for (int i=0; i<400; ++i) {
            if (i) snapshot += ',';
            snapshot += "[\"" + std::to_string(46815-i) + "\",\"0.04\",\"0\",\"4\"]";
        }
        snapshot += R"(],"asks":[)";
        for (int i=0; i<400; ++i) {
            if (i) snapshot += ',';
            snapshot += "[\"" + std::to_string(46816+i) + "\",\"1.5\",\"0\",\"2\"]";
        }
        snapshot += "]}]}";
        auto a = prefix + R"(update","data":[{"seqId":2,"prevSeqId":1,"ts":"1797244458108","bids":[["46815","0.05","0","4"]],"asks":[["46816","0","0","0"],["47216","0.25","0","1"]]}]})";
        auto b = prefix + R"(update","data":[{"seqId":1,"prevSeqId":2,"ts":"1797244458208","bids":[["46815","0.04","0","4"]],"asks":[["47216","0","0","0"],["46816","1.5","0","2"]]}]})";
        DepthBook book(m);
        book.apply(snapshot);
        measure("depth400+3changes", v, [&] {
            book.apply(book.sequence()==1 ? a : b);
            return book.top().ask;
        });
    }
}

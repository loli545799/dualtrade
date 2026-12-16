#pragma once
#include "dualtrade/matching.hpp"

namespace dt::workload {
constexpr unsigned symbols = 12;
constexpr unsigned warmup = symbols * 100;

struct Input {
    std::string depth, trade;
    Order order;
    unsigned expected;
};

inline std::string head(const Market& m, std::string_view channel) {
    return R"({"arg":{"channel":")" + std::string(channel) + R"(","instId":")" + m.symbol + R"("},)";
}

inline std::string snapshot(const Market& market) {
    auto levels = [](bool buy) {
        std::string s="[";
        for (int i=0; i<400; ++i) {
            if (i) s+=',';
            auto px = (buy ? 10000-i : 10100+i) * (unit/100);
            s+=R"([")"+format(px)+R"(","1","0","1"])";
        }
        return s+"]";
    };
    return head(market,"books") + R"("action":"snapshot","data":[{"seqId":0,"prevSeqId":-1,"ts":"1","bids":)"
        + levels(true) + R"(,"asks":)" + levels(false) + "}]}";
}

// Build the immutable tape outside the timed path. Each instrument has its
// own continuous depth sequence, trade IDs and FIFO. Alternate queue size.
inline Input generate(const Market& m, unsigned i) {
    const auto seq = i/symbols + 1;
    const auto ahead = 1 + seq%2;
    const auto fill = (seq + i%symbols)%3;
    auto ts = std::to_string(seq+1);
    auto suffix = std::to_string(i);
    return {
        head(m,"books") + R"("action":"update","data":[{"prevSeqId":)" + std::to_string(seq-1)
            + R"(,"seqId":)" + std::to_string(seq) + R"(,"ts":")" + ts
            + R"(","bids":[["100",")" + std::to_string(ahead) + R"(","0","1"]],"asks":[]}]})",
        head(m,"trades-all") + R"("data":[{"instId":")" + m.symbol + R"(","tradeId":")"
            + std::to_string(seq) + R"(","ts":")" + ts + R"(","side":"sell","px":"100","sz":")"
            + std::to_string(ahead+fill) + R"("}]})",
        {"dt"+std::string(24-suffix.size(),'0')+suffix,Side::buy,100*unit,2*unit}, fill
    };
}

struct alignas(64) Instrument {
    Market market;
    DepthBook book;
    TradeTape trades;
    MatchingEngine engine;
    std::uint64_t hash{14695981039346656037ull};
    unsigned processed{};

    explicit Instrument(unsigned i)
        : market(i%2 ? Venue::okx_swap : Venue::okx_spot, "SIM"+std::to_string(i/2)),
          book(market), trades(market),
          engine(market, Rules{unit/100,unit,unit,100*unit,0,0,0,0,i%2 ? unit/100 : unit}) {
        engine.on_book(book,book.apply(snapshot(market)));
    }

    void process(const Input& in, unsigned i) {
        if (i/symbols != processed++) throw std::runtime_error("per-symbol order violated");
        engine.on_book(book,book.apply(in.depth));
        engine.post(book,in.order,book.timestamp());
        for (const auto& t:trades.apply(in.trade)) engine.on_trade(t);
        const auto report = engine.cancel(in.order.id); // returns terminal report if already filled
        const auto expected_state = in.expected==2 ? State::filled : State::canceled;
        if (report.state!=expected_state || report.filled!=in.expected*unit ||
            engine.orders().active_size()!=0 || engine.fills().size()!=(in.expected ? 1u : 0u) ||
            (in.expected && (engine.fills()[0].id!=in.order.id || engine.fills()[0].size!=report.filled)))
            throw std::runtime_error("fill or terminal state mismatch");
        engine.clear_fills();
        hash = (hash ^ i ^ (static_cast<std::uint64_t>(report.state)<<48) ^ report.filled)*1099511628211ull;
    }
};
} // namespace dt::workload

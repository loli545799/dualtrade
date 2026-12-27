#include "dualtrade/depth.hpp"
#include "fixtures/count_allocations.hpp"

namespace {
using namespace dt;
#define CHECK(expr) do { if (!(expr)) throw std::runtime_error(#expr); } while (false)

void standard_updates() {
    const Market m(Venue::binance_spot);
    const Market other(Venue::binance_um);
    const auto live=m.public_feed();
    DepthBook book(m);
    book.track_changes(1);
    const auto now=Clock::time_point{std::chrono::seconds{10}};
    const std::array bids{Level{9*unit,unit,1},Level{10*unit,unit,1}};
    const std::array asks{Level{11*unit,unit,1}};
    const std::array remove{Level{10*unit,0,0}};
    const BookUpdate snap{m,true,-1,50,1000,bids,asks,now};
    const BookUpdate change{m,false,50,57,1001,remove,{},now};
    auto empty=[&] {
        CHECK(!book.ready());
        for (auto side:{Side::buy,Side::sell}) {
            CHECK(book.levels(side).empty());
            CHECK(book.changes(side).empty());
        }
    };
    CHECK(book.try_levels_at(change,now)==BookEvent::gap);
    Count allocations;
    count(allocations,[&] {
        CHECK(book.try_levels_at(snap,now)==BookEvent::snapshot);
        CHECK(book.top().source==m.key() && book.top().bid==10*unit);
        CHECK(book.try_levels_at(change,now)==BookEvent::change);
        CHECK(book.top().bid==9*unit && book.changes(Side::buy).size()==2);
        CHECK(book.try_levels_at({m,false,57,57,1002,{},{},now},now)==BookEvent::heartbeat);
        CHECK(book.revision()==2 && book.changes(Side::buy).empty());
        // A delayed duplicate cannot overwrite the latest revision.
        CHECK(book.try_levels_at(change,now)==BookEvent::gap);
        empty();
        CHECK(book.try_levels_at(snap,now)==BookEvent::snapshot);
        CHECK(book.try_levels_at({m,false,57,60,1003,{},{},now},now)==BookEvent::gap);
        empty();
        CHECK(book.try_levels_at(change,now)==BookEvent::gap);
        CHECK(book.try_levels_at(snap,now)==BookEvent::snapshot);
        CHECK(book.revision()==4);
    });
    CHECK(allocations.calls==0);
    for (auto foreign:{&other,&live}) {
        CHECK(book.try_levels_at(snap,now)==BookEvent::snapshot);
        CHECK(book.try_levels_at({*foreign,false,50,57,1001,remove,{},now},now)==BookEvent::malformed);
        empty();
    }
    CHECK(book.try_apply("pong")==BookEvent::malformed);
}

void quote_identity() {
    for (const auto venue : {Venue::okx_spot, Venue::okx_swap}) {
        const Market m(venue);
        const auto make_frame=[&](std::string_view extra, std::string_view ts) {
            return R"({"arg":{"channel":"bbo-tbt","instId":")"+m.symbol+
                   R"("},"data":[{)"+std::string(extra)+
                   R"("asks":[["11","1","0","1"]],"bids":[["10","1","0","1"]],"ts":")"+
                   std::string(ts)+R"(","seqId":7}]})";
        };
        Quote q;
        for (const auto& good : {make_frame("","5"),make_frame("\"instId\":\""+m.symbol+"\",","5")}) {
            CHECK(try_quote(m,good,q)==WireStatus::ok && q.source==m.key());
            auto parsed=parse_frame(m,good);
            CHECK(parsed && parsed->bid==q.bid && parsed->exchange_ms==5 && parsed->source==m.key());
        }
        for (const auto& bad : {make_frame(R"("instId":"ETH-USDT",)","5"),
                               make_frame(R"("instId":null,)","5"),make_frame("","0"),make_frame("","-1")}) {
            q.sequence=99;
            CHECK(try_quote(m,bad,q)==WireStatus::malformed);
            CHECK(q.source==m.key() && q.exchange_ms==5 && q.sequence==99);
            bool rejected=false;
            try { (void)parse_frame(m,bad); } catch (const std::exception&) { rejected=true; }
            CHECK(rejected);
        }
    }
}

void wire_identity() {
    const Market m(Venue::okx_spot);
    DepthBook book(m);
    constexpr auto snap=R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":"snapshot",
        "data":[{"prevSeqId":-1,"seqId":3,"ts":"5","bids":[["9","1","0","1"]],"asks":[["11","2","0","1"]]}]})";
    CHECK(book.try_apply(snap)==BookEvent::snapshot);
    CHECK(book.try_apply("pong")==BookEvent::control && book.ready());
    constexpr auto wrong=R"({"arg":{"channel":"books","instId":"BTC-USDT"},"action":"update",
        "data":[{"instId":"ETH-USDT","prevSeqId":3,"seqId":4,"ts":"6","bids":[],"asks":[]}]})";
    CHECK(book.try_apply(wrong)==BookEvent::malformed && !book.ready());

    TradeTape tape(m);
    std::span<const Trade> trades;
    constexpr auto mixed=R"({"arg":{"channel":"trades-all","instId":"BTC-USDT"},"data":[
        {"instId":"BTC-USDT","tradeId":"7","ts":"5","side":"buy","px":"9","sz":"1"},
        {"instId":"ETH-USDT","tradeId":"8","ts":"5","side":"buy","px":"9","sz":"1"}]})";
    CHECK(tape.try_apply(mixed,trades)==WireStatus::malformed && trades.empty());
    // A rejected batch must not advance the watermark past its valid prefix.
    constexpr auto valid=R"({"arg":{"channel":"trades-all","instId":"BTC-USDT"},"data":[
        {"instId":"BTC-USDT","tradeId":"7","ts":"5","side":"buy","px":"9","sz":"1"}]})";
    CHECK(tape.try_apply(valid,trades)==WireStatus::ok);
    CHECK(trades.size()==1 && trades[0].id==7 && trades[0].source==m.key());
}
} // namespace

int main() try {
    standard_updates();
    quote_identity();
    wire_identity();
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}

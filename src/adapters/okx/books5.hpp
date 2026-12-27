#pragma once
#include "dualtrade/depth.hpp"
#include "okx_scan.hpp"
#include "adapters/wire.hpp"

namespace dt::scan {
// https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel
// Each changed five-level view is a new snapshot (100 ms). seqId is
// present, but there is no incremental prevSeqId chain.
inline WireStatus five(const Market& m,std::string_view frame,BookPacket& p,Clock::time_point read) {
    if (frame=="pong") return WireStatus::control;
    Cursor c(frame);
    p.snapshot=true;
    p.prev=-1;
    p.received=read;
    p.checksum.reset();
    auto side=[&](auto& levels,std::size_t& n) {
        if (!c.take('[')) return false;
        n=0;
        do {
            if (n==5) return false;
            auto& v=levels[n++];
            if (!c.level(v.price,v.size,v.orders) || v.size<=0 || v.price<=0) return false;
        } while (c.take(','));
        return c.take(']');
    };
    auto row=[&](std::string_view k) {
        if (k=="asks") return side(p.asks,p.na) ? 1 : 0;
        if (k=="bids") return side(p.bids,p.nb) ? 2 : 0;
        if (k=="ts") return c.integer(p.ts) && p.ts>0 ? 4 : 0;
        if (k=="seqId") return c.integer(p.next) && p.next>=0 ? 8 : 0;
        if (k=="instId") return c.literal(m.symbol) ? 16 : 0;
        return 0;
    };
    auto root=c.object([&](std::string_view k){
        if (k=="arg") return c.argument(m,"books5") ? 1 : 0;
        if (k=="data") return c.take('[') && (c.object(row)&15)==15 && c.take(']') ? 2 : 0;
        if (k=="action") return c.literal("snapshot") ? 4 : 0;
        return 0;
    });
    if ((root&3)==3 && c.done()) return WireStatus::ok;
    unsigned char memory[8192];
    json::monotonic_resource arena(memory);
    boost::system::error_code ec;
    auto obj=json::parse(frame,ec,&arena);
    if (!ec && (wire::text(obj,"event")=="notice" ||
        (wire::text(obj,"event")=="subscribe" && wire::matches(obj,m,"books5")))) return WireStatus::control;
    return WireStatus::malformed;
}
} // namespace dt::scan

#pragma once
#include "dualtrade/depth.hpp"
#include "okx_scan.hpp"

namespace dt::scan {
inline thread_local std::uint64_t book_fallbacks{};
WireStatus dom_book(const Market&,std::string_view,BookPacket&,Clock::time_point);

inline bool book(const Market& m,std::string_view frame,BookPacket& packet,Clock::time_point read) {
    Cursor c(frame);
    packet.checksum.reset();
    // The action can follow the levels on the wire. Defer the snapshot
    // constraint until the entire object is known.
    bool deletion=false;
    auto side=[&](auto& levels,std::size_t& count){
        if (!c.take('[')) return false;
        count=0;
        if (c.take(']')) return true;
        do {
            if (count==levels.size()) return false;
            auto& v=levels[count++];
            if (!c.level(v.price,v.size,v.orders)) return false;
            deletion|=v.size==0;
        } while (c.take(','));
        return c.take(']');
    };
    auto row=[&](std::string_view key){
        if (key=="asks") return side(packet.asks,packet.na) ? 1 : 0;
        if (key=="bids") return side(packet.bids,packet.nb) ? 2 : 0;
        if (key=="ts") return c.integer(packet.ts) && packet.ts>0 ? 4 : 0;
        if (key=="seqId") return c.integer(packet.next) && packet.next>=0 ? 8 : 0;
        if (key=="prevSeqId") return c.integer(packet.prev) ? 16 : 0;
        if (key=="checksum") {
            std::int32_t crc;
            if (!c.integer(crc)) return 0;
            packet.checksum=crc;
            return 32;
        }
        return 0;
    };
    auto root=c.object([&](std::string_view key){
        if (key=="arg") return c.argument(m,"books") ? 1 : 0;
        if (key=="action") {
            std::string_view action;
            if (!c.text(action) || (action!="snapshot" && action!="update")) return 0;
            packet.snapshot=action=="snapshot";
            return 2;
        }
        if (key=="data") return c.take('[') && (c.object(row)&31)==31 && c.take(']') ? 4 : 0;
        return 0;
    });
    if (root!=7 || !c.done()) return false;
    if (packet.snapshot ? packet.prev!=-1 || deletion : packet.prev<0) return false;
    if (packet.next==packet.prev && (packet.nb || packet.na)) return false;
    packet.received=read;
    return true;
}
} // namespace dt::scan

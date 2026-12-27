#include "dualtrade/depth.hpp"
#include "dualtrade/builtin.hpp"
#include "adapters/wire.hpp"
#include "book_scan.hpp"

#include <algorithm>
#include <memory>

namespace dt {
namespace {
// Neither decoder invokes user callbacks while JSON is live. Only typed
// levels and trades escape. Workers share this storage across instruments,
// never across threads, and never reserve a half-megabyte call frame.
struct FrameScratch {
    alignas(64) unsigned char values[512*1024];
    alignas(64) unsigned char parser[96*1024];
};

FrameScratch& scratch() {
    thread_local auto buffer = std::make_unique_for_overwrite<FrameScratch>();
    return *buffer;
}

WireStatus parse_feed(std::string_view frame,json::monotonic_resource& arena,FrameScratch& memory,
                      json::value& root,const Market& m,std::string_view channel) {
    json::parser parser({}, {}, memory.parser);
    parser.reset(&arena);
    boost::system::error_code ec;
    parser.write(frame,ec);
    if (ec || !okx(m)) return WireStatus::malformed;
    root=parser.release();
    auto event=wire::field(root,"event");
    if (wire::text(event)=="notice") return WireStatus::control;
    if (!wire::matches(root,m,channel)) return WireStatus::malformed;
    if (!event) return WireStatus::ok;
    return wire::text(event)=="subscribe" ? WireStatus::control : WireStatus::malformed;
}
} // namespace

WireStatus decode_book(const Market& m,std::string_view frame,BookPacket& result,Clock::time_point start) {
#ifndef DT_DOM_ONLY
    if (!okx(m)) return WireStatus::malformed;
    if (frame=="pong") return WireStatus::control;
    if (scan::book(m,frame,result,start)) return WireStatus::ok;
    ++scan::book_fallbacks;
#endif
    return scan::dom_book(m,frame,result,start);
}

WireStatus scan::dom_book(const Market& m,std::string_view frame,BookPacket& result,Clock::time_point start) {
    if (!okx(m)) return WireStatus::malformed;
    if (frame=="pong") return WireStatus::control;
    auto& memory=scratch();
    json::monotonic_resource arena(memory.values);
    json::value root(&arena);
    auto code=parse_feed(frame,arena,memory,root,m,"books");
    if (code!=WireStatus::ok) return code;
    auto row=wire::single(root);
    auto action=wire::text(root,"action");
    result.received=start;
    result.snapshot=action=="snapshot";
    if (!row || (!result.snapshot && action!="update") ||
        !wire::integer(wire::field(*row,"prevSeqId"),result.prev) ||
        !wire::integer(wire::field(*row,"seqId"),result.next) || result.next<0 ||
        !wire::integer(wire::field(*row,"ts"),result.ts) || result.ts<=0 ||
        (result.snapshot ? result.prev!=-1 : result.prev<0)) return WireStatus::malformed;
    // The fast scanner defers rows with an extra instrument field to us.
    if (auto id=wire::field(*row,"instId"); id && wire::text(id)!=m.symbol)
        return WireStatus::malformed;
    std::int32_t checksum{};
    result.checksum.reset();
    if (wire::integer(wire::field(*row,"checksum"),checksum)) result.checksum=checksum;
    auto levels=[&](auto& dest,std::size_t& size,std::string_view key) {
        auto rows=wire::array(*row,key);
        if (!rows || rows->size()>dest.size()) return false;
        size=0;
        for (const auto& value:*rows) {
            auto r=value.if_array();
            auto& level=dest[size++];
            if (!r || r->size()<4 || !wire::amount(wire::text(&(*r)[0]),level.price) || !level.price ||
                !wire::amount(wire::text(&(*r)[1]),level.size) || (result.snapshot && !level.size) ||
                !wire::integer(&(*r)[3],level.orders)) return false;
        }
        return true;
    };
    if (!levels(result.bids,result.nb,"bids") || !levels(result.asks,result.na,"asks") ||
        (result.prev==result.next && (result.nb || result.na))) return WireStatus::malformed;
    return WireStatus::ok;
}

BookEvent DepthBook::apply(std::string_view frame) { return checked(try_apply(frame)); }

BookEvent DepthBook::try_apply(std::string_view frame) {
    BookPacket packet;
    auto status=decode_book(market_,frame,packet,Clock::now());
    if (status==WireStatus::control) return BookEvent::control;
    if (status!=WireStatus::ok) {reset(); return BookEvent::malformed;}
    return try_levels(packet.view(market_));
}

TradeTape::TradeTape(Market m) : market_(std::move(m)) {
    require(okx(market_), "trades-all requires an OKX market");
    batch_.reserve(16);
}
std::span<const Trade> TradeTape::apply(std::string_view frame) {
    std::span<const Trade> result;
    require(try_apply(frame,result)!=WireStatus::malformed,"invalid trades");
    return result;
}

WireStatus TradeTape::try_apply(std::string_view frame,std::span<const Trade>& out) {
    out={};
    batch_.clear();
    if (frame=="pong") return WireStatus::control;
    auto& memory=scratch();
    json::monotonic_resource arena(memory.values);
    json::value root(&arena);
    auto code=parse_feed(frame,arena,memory,root,market_,"trades-all");
    if (code!=WireStatus::ok) return code;
    auto rows=wire::array(root,"data");
    if (!rows) return WireStatus::malformed;
    for (const auto& row:*rows) {
        auto side=wire::text(row,"side");
        Trade t{};
        t.source=market_.key();
        t.taker=side=="buy" ? Side::buy : Side::sell;
        if (wire::text(row,"instId")!=market_.symbol || (side!="buy" && side!="sell") ||
            !wire::integer(wire::field(row,"tradeId"),t.id) || t.id<=0 ||
            !wire::integer(wire::field(row,"ts"),t.timestamp) || t.timestamp<=0 ||
            !wire::amount(wire::text(row,"px"),t.price) || !t.price ||
            !wire::amount(wire::text(row,"sz"),t.size) || !t.size) return WireStatus::malformed;
        if (t.id>last_) batch_.push_back(t);
    }
    bool conflict=false;
    if (batch_.size()>1) {
        std::sort(batch_.begin(),batch_.end(),[](auto& x,auto& y){return x.id<y.id;});
        auto end=std::unique(batch_.begin(),batch_.end(),[&](const auto& x,const auto& y){
            if (x.id!=y.id) return false;
            if (x.timestamp!=y.timestamp || x.taker!=y.taker || x.price!=y.price || x.size!=y.size)
                conflict=true;
            return true;
        });
        if (conflict) return WireStatus::malformed;
        batch_.erase(end,batch_.end());
    }
    if (!batch_.empty()) last_=batch_.back().id;
    out=batch_;
    return WireStatus::ok;
}
} // namespace dt

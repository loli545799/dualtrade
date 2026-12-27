#include "wire.hpp"
#include "adapters/okx/okx_scan.hpp"
#include "dualtrade/builtin.hpp"
namespace dt {
WireStatus try_quote(const Market& m,std::string_view frame,Quote& out) {
#ifndef DT_DOM_ONLY
    if (okx(m)) {
        if (frame=="pong") return WireStatus::control;
        Quote q;
        if (scan::quote(m,frame,q)) {
            q.received=Clock::now();
            q.source=m.key();
            out=q;
            return WireStatus::ok;
        }
        ++scan::quote_fallbacks;
    }
#endif
    return scan::dom_quote(m,frame,out);
}

WireStatus scan::dom_quote(const Market& m,std::string_view frame,Quote& out) {
    if (frame=="pong") return WireStatus::control;
    unsigned char scratch[8192];
    json::monotonic_resource arena(scratch);
    boost::system::error_code ec;
    auto root=json::parse(frame,ec,&arena);
    if (ec || !root.is_object()) return WireStatus::malformed;
    Quote q;
    if (okx(m)) {
        if (auto event=wire::field(root,"event")) {
            auto action=wire::text(event);
            return (action=="notice" || action=="subscribe") ? WireStatus::control : WireStatus::malformed;
        }
        auto row=wire::single(root);
        if (!row || !wire::matches(root,m,"bbo-tbt") || !wire::matches_optional_instrument(*row,m))
            return WireStatus::malformed;
        auto side=[&](std::string_view key,Fixed& price,Fixed& qty) {
            auto levels=wire::array(*row,key);
            if (!levels || levels->empty()) return false;
            auto level=levels->front().if_array();
            return level && level->size()>=2 && wire::amount(wire::text(&(*level)[0]),price) &&
                   wire::amount(wire::text(&(*level)[1]),qty);
        };
        if (!side("bids",q.bid,q.bid_size) || !side("asks",q.ask,q.ask_size) ||
            !wire::integer(wire::field(*row,"seqId"),q.sequence) ||
            !wire::integer(wire::field(*row,"ts"),q.exchange_ms) || q.exchange_ms<=0)
            return WireStatus::malformed;
    } else if (&m.adapter()==&exchange_ops<BinanceSpot> || &m.adapter()==&exchange_ops<BinanceUm>) {
        if (wire::text(root,"s")!=m.symbol || !wire::amount(wire::text(root,"b"),q.bid) ||
            !wire::amount(wire::text(root,"a"),q.ask) || !wire::amount(wire::text(root,"B"),q.bid_size) ||
            !wire::amount(wire::text(root,"A"),q.ask_size) ||
            !wire::integer(wire::field(root,"u"),q.sequence)) return WireStatus::malformed;
    } else return WireStatus::malformed;
    if (q.bid<=0 || q.ask<=q.bid || q.bid_size<=0 || q.ask_size<=0) return WireStatus::malformed;
    q.received=Clock::now();
    q.source=m.key();
    out=q;
    return WireStatus::ok;
}
} // namespace dt

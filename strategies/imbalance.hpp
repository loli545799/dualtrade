#pragma once
#include "sample.hpp"
namespace dt::strategy {
struct Imbalance {
    static constexpr std::string_view name="imbalance";
    Parameters p;
    __int128_t bid{},ask{};
    Fixed last{};
    bool initialized{};
    Side taker{};
    explicit Imbalance(Parameters params):p(params) {}
    void on_book(Context&,const DepthBook& b,BookEvent event) noexcept {
        if (p.incremental && initialized && event==BookEvent::change && b.tracked()==p.levels) {
            for (const auto& l:b.changes(Side::buy)) bid+=l.new_size-l.old_size;
            for (const auto& l:b.changes(Side::sell)) ask+=l.new_size-l.old_size;
            return;
        }
        initialized=true;
        auto sum=[&](Side side) {
            auto levels=b.levels(side);
            __int128_t result{};
            for (const auto& l:levels.first(std::min<std::size_t>(p.levels,levels.size()))) result+=l.size;
            return result;
        };
        bid=sum(Side::buy);
        ask=sum(Side::sell);
    }
    void on_trade(Context&,const Trade& t) noexcept {last=t.price;taker=t.taker;}
    ChildRequest warm(const Quote& q,const Rules& r) const noexcept {
        auto order=Sample(p).warm(q,r);
        bool buy=bid>ask || (bid==ask && taker==Side::buy);
        order.side=buy ? Side::buy : Side::sell;
        order.price=buy ? q.bid : q.ask;
        if (p.quantity) order.size=p.quantity;
        return order;
    }
    void on_quote(Context& c,const Quote& q) noexcept {
        if (!c.trading_status().ready() || !last || !bid || !ask || !c.orders().empty()) return;
        auto order=warm(q,c.rules());
        if (order.side==taker || std::max(bid,ask)>2*std::min(bid,ask)) c.place(order);
    }
    void on_command(Context&,const Command& cmd) noexcept {
        if (cmd.kind==CommandKind::parameter && std::string_view(cmd.key)=="quantity" && cmd.value>0)
            p.quantity=cmd.value;
    }
};
} // namespace dt::strategy

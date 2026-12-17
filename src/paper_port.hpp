#pragma once
#include "dualtrade/matching.hpp"
#include "dualtrade/strategy.hpp"
#include <cstdio>

namespace dt::strategy {
class PaperPort {
    const Market& market_;
    Rules rules_;
    MatchingEngine match_;
    const DepthBook* book_{};
    std::array<ClientId,safety::pool> keys_;
public:
    static constexpr bool shadow=false,paper=true;
    PaperPort(const Market& m,Rules r):market_(m),rules_(r),match_(m,r) {
        match_.reserve_orders(keys_.size(),safety::working);
        match_.prime();
        for (unsigned i=0;i<keys_.size();++i) {
            char id[27];
            std::snprintf(id,sizeof id,"dt%024x",i+1);
            keys_[i]=id;
        }
    }
    const ClientId& key(unsigned i) const noexcept {return keys_[i];}
    bool connected() const noexcept {return true;}
    unsigned generation() const noexcept {return 1;}
    const ManagedOrder* find(std::string_view id) const noexcept {return match_.orders().find(id);}
    void on_book(const DepthBook& b,BookEvent event) {
        book_=&b;
        match_.on_book(b,event);
    }
    void on_trade(const Trade& t) {
        match_.clear_fills();
        match_.on_trade(t);
    }
    Block place(const Order& order,const Quote& q) noexcept {
        match_.clear_fills();
        return book_ && match_.try_place(*book_,order,q.exchange_ms,Clock::now()) ?
            Block::none : Block::invalid;
    }
    Block cancel(const Order& o) noexcept {
        auto entry=find(o.id);
        if (!entry) return Block::invalid;
        if (!terminal(entry->report.state)) match_.cancel(o.id);
        return Block::none;
    }
    void settle(const Order&,const Report&) noexcept {}
};
static_assert(ExecutionPort<PaperPort>);
} // namespace dt::strategy

#include "dualtrade/matching.hpp"
#include <boost/multiprecision/cpp_int.hpp>
#include <algorithm>
#include <limits>

namespace dt {
namespace {
void ensure(bool valid, const char* reason) {
    if (!valid) throw std::invalid_argument(reason);
}
} // namespace

MatchingEngine::MatchingEngine(Market market, Rules rules, Fees fees)
    : market_(std::move(market)), rules_(rules), fees_(fees) {
    ensure(rules.contract > 0, "invalid paper market");
    ensure(fees.maker_bps >= 0 && fees.maker_bps <= 10000 &&
           fees.taker_bps >= 0 && fees.taker_bps <= 10000, "invalid fee rate");
}

bool MatchingEngine::synchronized(const DepthBook& book) const noexcept {
    return book.ready() && source_==&book && revision_==book.revision() &&
           market_.same_instrument(book.market()) && book.sequence()==sequence_;
}
void MatchingEngine::check_book(const DepthBook& book) const {
    ensure(synchronized(book),"unsynchronized paper book");
}

Block MatchingEngine::try_place(const DepthBook& book,const Order& o,const Quote& q,Clock::time_point now) {
    if (!synchronized(book)) return Block::recovering;
    // Verified 2026-12-17, OKX v5 WS Order book channel (sequence ID):
    // books sends empty sides after ~60 s without a change, with the same
    // seqId and prevSeqId. Twin may discard it. Only the decision BBO ages.
    if (q.received>now || q.received<now-safety::stale)
        return Block::stale;
    if (o.reduce_only || order_error(market_,o,rules_,q,now) || orders_.find(o.id)) return Block::invalid;
    if (orders_.size()>=safety::pool) return Block::capacity;
    if (orders_.active_size()>=safety::working) return Block::risk;
    // Local simplification only. Venue self-trade prevention is not modeled.
    bool self=o.side==Side::buy ? !asks_.empty() && o.price>=asks_.begin()->first
                               : !bids_.empty() && o.price<=bids_.begin()->first;
    if (self && o.type!=OrderType::post_only) return Block::risk;
    if (o.type==OrderType::post_only) {
        // Validate against the strategy BBO. The matching book can differ
        // on the other socket, in which case a passive order cannot rest.
        auto top=book.top();
        if (self || (o.side==Side::buy ? o.price>=top.ask : o.price<=top.bid)) {
            orders_.submit(o);
            orders_.apply(o,{State::canceled,0});
        } else rest(book,o,q.exchange_ms,nullptr);
    } else sweep(book,o);
    return Block::none;
}

void MatchingEngine::disconnect() noexcept {
    orders_.cancel_simulated();
    resting_.clear();
    bids_.clear();
    asks_.clear();
    source_ = nullptr;
    revision_ = 0;
    spent_bids_.clear();
    spent_asks_.clear();
    sequence_ = -1;
}

void MatchingEngine::on_book(const DepthBook& book, BookEvent event) {
    ensure(market_.same_instrument(book.market()), "invalid paper book");
    // Venue sequence numbers can be reused. The local revision also catches
    // a valid update skipped between the decoder and this instrument owner.
    if (!book.ready() || book.last_update()!=event ||
        (event!=BookEvent::snapshot && (event!=BookEvent::change || source_!=&book ||
         book.revision()!=revision_+1))) {
        disconnect();
        throw SequenceGap("paper snapshot required");
    }
    if (event == BookEvent::snapshot) disconnect();
    source_ = &book;
    revision_ = book.revision();
    sequence_ = book.sequence();

    auto update = [&](Side side, auto& resting, auto& spent) {
        for (auto it = spent.begin(); it != spent.end();) {
            const auto visible = book.size_at(side, it->first);
            auto& v = it->second;
            // An unrelated delta must not replenish liquidity swept by a local IOC.
            v.consumed -= std::min(v.consumed, std::max<Fixed>(0, v.previous - visible));
            v.previous = visible;
            if (!v.consumed) it = spent.erase(it);
            else ++it;
        }
        for (auto& [price, queue] : resting) {
            const auto visible = book.size_at(side, price);
            Fixed removed = std::max<Fixed>(0, queue.external - visible);
            if (removed) queue.remember(book.timestamp(),removed);
            // Missing external quantity is treated as cancellations from the
            // back. Only actual trade prints produce a passive fill.
            for (auto it = queue.fifo.rbegin(); removed && it != queue.fifo.rend(); ++it) {
                const auto amount = std::min(removed, it->ahead);
                it->ahead -= amount;
                queue.external -= amount;
                removed -= amount;
            }
        }
    };
    update(Side::buy, bids_, spent_bids_);
    update(Side::sell, asks_, spent_asks_);
}

void MatchingEngine::post(const DepthBook& book, const Order& o, std::int64_t placed_ms) {
    check_book(book);
    check_order(market_, o, rules_, book.top());
    ensure(!o.reduce_only, "paper positions are not modeled");
    ensure(o.side == Side::buy ? asks_.empty() || o.price < asks_.begin()->first
                               : bids_.empty() || o.price > bids_.begin()->first,
           "order crosses another local order");
    rest(book,o,placed_ms,nullptr);
}
void MatchingEngine::rest(const DepthBook& book,const Order& o,std::int64_t placed_ms,
                          const ManagedOrder* existing) {
    const auto visible = book.size_at(o.side, o.price);
    auto post_at = [&](auto& levels) {
        auto [pos, created] = levels.try_emplace(o.price,&pool_);
        auto& level = pos->second;
        const auto ahead = std::max<Fixed>(0, visible - level.external);
        // Stage the list node and its reverse index before committing to the
        // order manager. A duplicate or failed allocation must not change FIFO.
        auto it = level.fifo.end();
        try {
            it = level.fifo.insert(it,{nullptr,ahead,std::max(placed_ms,book.timestamp())});
            auto [index, added] = resting_.try_emplace(boost::static_string<26>(o.id),it);
            ensure(added,"duplicate client ID");
            try {
                it->entry = existing ? existing : &orders_.submit(o);
            } catch (...) {
                resting_.erase(index);
                throw;
            }
        } catch (...) {
            if (it!=level.fifo.end()) level.fifo.erase(it);
            if (created) levels.erase(pos);
            throw;
        }
        level.external += ahead;
    };
    if (o.side == Side::buy) post_at(bids_);
    else post_at(asks_);
    if (!existing || !existing->report.filled) orders_.apply(o,{State::live,0});
}

void MatchingEngine::execute(const ManagedOrder& entry, Fixed price, Fixed size, bool maker, std::int64_t ts) {
    using Wide = boost::multiprecision::int256_t;
    const auto& o = entry.order;
    ensure(size > 0 && size <= o.size - entry.report.filled, "overfill");
    const Fixed cumulative = entry.report.filled + size;
    const auto bps = maker ? fees_.maker_bps : fees_.taker_bps;
    Fixed fee{};
    if (bps) {
        const auto charge = Wide(price) * size * rules_.contract * bps / (Wide(unit) * unit * 10000);
        ensure(charge <= std::numeric_limits<Fixed>::max(), "fee overflow");
        fee = Fixed(charge);
    }
    fills_.push_back({boost::static_string<26>(o.id),price,size,fee,maker,ts});
    Report report{cumulative==o.size ? State::filled : State::partial,cumulative};
    report.value=entry.report.value+__int128_t(price)*size;
    report.average=Fixed(report.value/cumulative);
    report.fill_price=price;
    report.fill_size=size;
    report.fill_time=ts;
    report.fee=entry.report.fee-fee;
    report.fee_ccy="USDT";
    report.has_fee=true;
    orders_.apply(o,report);
}

void MatchingEngine::on_trade(const Trade& t) {
    ensure(!t.source.exchange || t.source==market_.key(), "trade instrument mismatch");
    ensure(t.taker==Side::buy || t.taker==Side::sell, "invalid trade side");
    ensure(t.size > 0 && t.price > 0 && t.id > 0 && t.timestamp > 0, "invalid trade");
    if (t.id <= last_trade_) return;
    last_trade_ = t.id;
    if (sequence_ < 0) return;
    Fixed left = t.size;
    auto match = [&](auto& levels, auto eligible) {
        while (left && !levels.empty() && eligible(levels.begin()->first)) {
            auto& [px, q] = *levels.begin();
            while (!q.reductions.empty() && q.reductions.front().first < t.timestamp)
                q.reductions.pop_front();
            // A print delayed behind its own depth decrement must not advance
            // our queue position a second time.
            while (left && px == t.price && !q.reductions.empty()) {
                auto& removed = q.reductions.front().second;
                auto accounted = Fixed(std::min<__int128_t>(left,removed));
                left -= accounted;
                removed -= accounted;
                if (!removed) q.reductions.pop_front();
            }
            while (left && !q.fifo.empty()) {
                auto& first = q.fifo.front();
                if (t.timestamp < first.placed) return;
                // A print through our price has already cleared better public
                // prices. At the exact price we must exhaust the queue first.
                auto consumed = px == t.price ? std::min(first.ahead, left) : first.ahead;
                if (px == t.price) left -= consumed;
                first.ahead -= consumed;
                q.external -= consumed;
                if (!left) break;
                const auto& entry = *first.entry;
                const auto amount = std::min(left, entry.order.size - entry.report.filled);
                execute(entry, px, amount, true, t.timestamp);
                left -= amount;
                if (entry.report.state == State::filled) {
                    resting_.erase(boost::static_string<26>(entry.order.id));
                    q.fifo.pop_front();
                }
            }
            if (q.fifo.empty()) levels.erase(levels.begin());
        }
    };
    if (t.taker == Side::sell) match(bids_, [&](Fixed px) { return px >= t.price; });
    else match(asks_, [&](Fixed px) { return px <= t.price; });
}

Report MatchingEngine::ioc(const DepthBook& book, const Order& o) {
    check_book(book);
    check_paper_ioc(market_, o, rules_, book.top());
    ensure(!o.reduce_only, "paper positions are not modeled");
    return sweep(book,o);
}

Report MatchingEngine::sweep(const DepthBook& book,const Order& o) {
    const auto& entry = orders_.submit(o);
    const bool buy = o.side == Side::buy;
    auto& spent = buy ? spent_asks_ : spent_bids_;
    auto levels=book.levels(buy ? Side::sell : Side::buy);
    if (o.type==OrderType::fok) {
        auto left=o.size;
        for (auto level:levels) {
            if (buy ? level.price>o.price || (!asks_.empty() && asks_.begin()->first<=level.price)
                    : level.price<o.price || (!bids_.empty() && bids_.begin()->first>=level.price)) break;
            auto it=spent.find(level.price);
            auto consumed=it==spent.end() ? 0 : it->second.consumed;
            left-=std::min(left,std::max<Fixed>(0,level.size-consumed));
            if (!left) break;
        }
        if (left) {
            orders_.apply(o,{State::canceled,0});
            return entry.report;
        }
    }
    for (auto level : levels) {
        if (buy ? level.price > o.price : level.price < o.price) break;
        if (buy ? !asks_.empty() && asks_.begin()->first <= level.price
                : !bids_.empty() && bids_.begin()->first >= level.price) break;
        auto& v = spent[level.price];
        v.previous = level.size;
        auto amount = std::min(o.size - entry.report.filled, level.size - v.consumed);
        if (amount <= 0) continue;
        execute(entry, level.price, amount, false, book.timestamp());
        v.consumed += amount;
        if (terminal(entry.report.state)) return entry.report;
    }
    if (o.type==OrderType::limit) rest(book,o,book.timestamp(),&entry);
    else orders_.apply(o,{State::canceled,entry.report.filled});
    return entry.report;
}

Report MatchingEngine::cancel(std::string_view id) {
    auto& entry = orders_.at(id);
    if (terminal(entry.report.state)) return entry.report;
    auto remove = [&](auto& levels) {
        auto& q = levels.at(entry.order.price);
        auto index = resting_.find(boost::static_string<26>(id));
        ensure(index != resting_.end(), "missing paper order");
        auto it = index->second;
        ensure(it->entry == &entry, "corrupt queue index");
        if (auto next = std::next(it); next != q.fifo.end()) next->ahead += it->ahead;
        else q.external -= it->ahead;
        resting_.erase(index);
        q.fifo.erase(it);
        if (q.fifo.empty()) levels.erase(entry.order.price);
    };
    if (entry.order.side == Side::buy) remove(bids_);
    else remove(asks_);
    orders_.apply(entry.order, {State::canceled, entry.report.filled});
    return entry.report;
}

Report paper_match(const Order& o, Report previous, const Quote& q) {
    if (terminal(previous.state)) return previous;
    ensure(previous.filled >= 0 && previous.filled < o.size, "invalid paper order");
    const bool buy = o.side == Side::buy;
    if (buy ? q.ask > o.price : q.bid < o.price) return previous;
    auto available = buy ? q.ask_size : q.bid_size;
    ensure(available > 0, "empty liquidity");
    auto filled = previous.filled + std::min(available, o.size - previous.filled);
    return {filled == o.size ? State::filled : State::partial, filled};
}
} // namespace dt

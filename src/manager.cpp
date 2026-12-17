#include "dualtrade/manager.hpp"
#include "dualtrade/exchange.hpp"
#include "json.hpp"
#include "dualtrade/position.hpp"
#include <algorithm>

namespace dt {
void OrderManager::reserve(std::size_t orders, std::size_t working) {
    entries_.reserve(orders);
    active_.reserve(working);
    const auto before = nodes_.size();
    if (orders <= before) return;
    nodes_.resize(orders);
}

OrderManager::Node& OrderManager::insert(const Order& order, Report report, std::int64_t time) {
    const auto index = entries_.size();
    if (index == nodes_.size()) nodes_.emplace_back();
    auto& node = nodes_[index];
    node.entry.order = order;
    node.entry.report = report;
    node.entry.update_ms = time;
    node.slot = active_.size();
    auto [it, added] = entries_.try_emplace(node.entry.order.id, &node);
    require(added, "duplicate client ID");
    if (terminal(report.state)) return node;
    try {
        active_.push_back(&node);
    } catch (...) {
        entries_.erase(it);
        throw;
    }
    return node;
}

void OrderManager::close(Node& node) noexcept {
    // Move the last pointer into the hole and repair its reverse index.
    auto* last = active_.back();
    active_[node.slot] = last;
    last->slot = node.slot;
    active_.pop_back();
}

void OrderManager::cancel_simulated() noexcept {
    for (auto* node : active_) node->entry.report.state = State::canceled;
    active_.clear();
}

const ManagedOrder& OrderManager::submit(const Order& o) {
    check_id(o.id);
    require(o.size > 0 && o.price > 0, "invalid order");
    return insert(o, {}, 0).entry;
}

const ManagedOrder* OrderManager::find(std::string_view id) const {
    auto it = entries_.find(id);
    return it == entries_.end() ? nullptr : &it->second->entry;
}

std::vector<Order> OrderManager::active() const {
    std::vector<Order> result;
    result.reserve(active_.size());
    for (const auto* node : active_) result.push_back(node->entry.order);
    return result;
}

bool OrderManager::apply(const Order& o, Report next, std::int64_t time) {
    auto result=try_apply(o,next,time);
    require(result.has_value(),"invalid order update");
    return *result;
}

std::optional<bool> OrderManager::try_apply(const Order& o, Report next, std::int64_t time) {
    if (!valid_id(o.id)) return {};
    auto it = entries_.find(o.id);
    auto* old = it == entries_.end() ? nullptr : &it->second->entry;
    if (old && old->order.size && o.size)
        require(o.side == old->order.side && o.price == old->order.price && o.size == old->order.size,
                "conflicting order details");
    const Fixed size = old && old->order.size ? old->order.size : o.size;
    if (!(next.filled >= 0 && (!size || next.filled <= size))) return {};
    if (next.state == State::filled)
        if (!(next.filled && (!size || size == next.filled))) return {};
    if (next.state == State::partial)
        if (!(next.filled && (!size || next.filled < size))) return {};
    if (next.state == State::live || next.state == State::accepted || next.state == State::rejected)
        if (!(!next.filled)) return {};
    if (!old) {
        insert(o, next, time);
        return true;
    }
    const auto previous = old->report;
    if (terminal(previous.state) || (time && time < old->update_ms) || next.filled < previous.filled)
        return false;
    if (next.state == State::unknown || (next.state == State::accepted && previous.state != State::unknown))
        return false;
    if (!old->order.size && o.size) {
        // Keep the identity immutable when enriching a journal-only order.
        old->order.side = o.side;
        old->order.price = o.price;
        old->order.size = o.size;
        old->order.reduce_only = o.reduce_only;
        old->order.type=o.type;
        old->order.parent=o.parent;
    }
    old->update_ms = std::max(old->update_ms, time);
    if (previous.state == next.state && previous.filled == next.filled) return false;
    if (next.exchange_id.empty()) next.exchange_id=previous.exchange_id;
    else if (!previous.exchange_id.empty() && previous.exchange_id!=next.exchange_id) return {};
    if (next.fee_ccy.empty()) next.fee_ccy=previous.fee_ccy;
    else if (previous.fee && previous.fee_ccy!=next.fee_ccy) return {};
    if (!next.has_fee && !next.fee) next.fee=previous.fee;
    if (!next.average && previous.filled==next.filled) {
        next.average=previous.average;
        next.value=previous.value;
    }
    old->report = next;
    if (terminal(next.state)) close(*it->second);
    return true;
}

PositionBook PositionBook::snapshot(const Market& m,const AccountSnapshot& data) {
    PositionBook result;
    if (m.traits().perpetual) {
        if (data.positions.size()>1) throw ApiError("expected net mode");
        for (const auto& p:data.positions) {
            if (p.symbol!=m.symbol || p.unit!=PositionUnit::contracts ||
                !accounting_amount(p.quantity,result.net) ||
                (result.net && (!accounting_amount(p.average,result.average) || result.average<=0)))
                throw ApiError("invalid net position");
        }
    } else for (const auto& b:data.balances) if (b.asset==m.base) {
        if (!b.wallet || !accounting_amount(*b.wallet,result.net)) throw ApiError("invalid spot wallet");
        result.basis_known=!result.net;
    }
    return result;
}

void apply_pending(const Market& m, OrderManager& orders, const Reply& reply, const OnOrder& callback) {
    auto parse=m.adapter().pending;
    require(parse, "pending orders unsupported");
    parse(m,orders,reply,callback);
}
} // namespace dt

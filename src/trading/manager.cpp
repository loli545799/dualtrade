#include "dualtrade/trading/oms.hpp"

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
    if (!added) throw std::runtime_error("duplicate client ID");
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
    if (o.size <= 0 || o.price <= 0) throw std::runtime_error("invalid order");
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
    if (!result) throw std::runtime_error("invalid order update");
    return *result;
}

std::optional<bool> OrderManager::try_apply(const Order& o, Report next, std::int64_t time) {
    if (!valid_id(o.id)) return {};
    auto it = entries_.find(o.id);
    if (it == entries_.end()) {
        if (time < 0 || !valid_report(next, o.size)) return {};
        insert(o, next, time);
        return true;
    }
    auto& node = *it->second;
    auto changed = merge_report(node.entry, o, next, time);
    if (changed.value_or(false) && terminal(node.entry.report.state)) close(node);
    return changed;
}
} // namespace dt

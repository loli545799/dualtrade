#pragma once
#include "orders.hpp"
#include <algorithm>

namespace dt {
// Non-bursting refill. Tokens are returned exactly two seconds after use.
// The smaller single-order bucket is shared across single and batch sends
// for each action. This is stricter than the separate 300-order bucket.
class Tokens {
    std::array<Clock::time_point,safety::single> due_{};
    unsigned head_{};
public:
    bool take(unsigned n,Clock::time_point t) noexcept {
        if (!n || n>due_.size() || due_[(head_+n-1)%due_.size()]>t) return false;
        while (n--) {
            due_[head_]=t+safety::period;
            head_=(head_+1)%due_.size();
        }
        return true;
    }
};
struct Queued {
    Action action{};
    Order order{};
    Clock::time_point queued{};
    unsigned position{};
    std::int64_t expires{};
};
// Single owner. Keep completed and interrupted sends across reconnects.
// One placement and at most one cancel on each of two private generations.
struct WriteTrace {
    struct Sample {
        ClientId id{};
        Action action{};
        unsigned position{};
        Clock::time_point queued{},initiated{},completed{};
    };
    std::array<Sample,3*safety::pool> rows{};
    unsigned size{},first{},dropped{};
    void boundary() noexcept {first=size;}
    void append(const Queued& q) noexcept {
        if (size==rows.size()) {++dropped;return;}
        rows[size++]={q.order.id,q.action,q.position,q.queued};
    }
    void initiated(Clock::time_point t) noexcept {
        for (auto i=first;i<size;++i) rows[i].initiated=t;
    }
    void complete(Clock::time_point t) noexcept {
        for (auto i=first;i<size;++i) rows[i].completed=t;
        boundary();
    }
};
// A queued cancellation must never overtake its own placement.
class Outbox {
    std::array<Queued,32> items_{};
    unsigned count_{};
public:
    unsigned size() const noexcept {return count_;}
    bool full() const noexcept {return count_==items_.size();}
    const Queued& front() const noexcept {return items_[0];}
    bool push(Action action,const Order& o,Clock::time_point t,std::int64_t expires) noexcept {
        if (full()) return false;
        unsigned pos=count_;
        if (action==Action::cancel) {
            while (pos && items_[pos-1].action==Action::place && items_[pos-1].order.id!=o.id) {
                items_[pos]=items_[pos-1];
                --pos;
            }
        }
        items_[pos]={action,o,t,pos+1,expires};
        ++count_;
        return true;
    }
    std::span<const Queued> next(unsigned max=safety::batch_size) const noexcept {
        unsigned n=0;
        while (n<std::min({count_,max,safety::batch_size}) && items_[n].action==items_[0].action) ++n;
        return {items_.data(),n};
    }
    void pop(unsigned n) noexcept {
        if (n<count_) std::move(items_.begin()+n,items_.begin()+count_,items_.begin());
        count_-=n;
    }
};
} // namespace dt

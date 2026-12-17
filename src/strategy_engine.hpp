#pragma once
#include "record.hpp"
#include "minutes.hpp"
#include <atomic>

namespace dt::strategy {
template<Strategy S,ExecutionPort P> struct Engine {
    Dispatcher<S> d;
    P& port;
    Metrics& metrics;
    profile::Minutes* minutes{};
    RunStop& kill;
    Fixed opening_base{};
    Parents parents;
    Capture tape;
    bool observing{},recovering{},stopping{},failed{};
    Time now{},decision{},next{};
    std::array<Input,128> pending;
    unsigned head{},tail{};
    Id serial{},rejections{};
    bool bbo_stale=true;
    std::uint64_t ticks{};
    struct Child {
        Order order;
        Report report{};
        std::uint64_t canceled_on{},retry_tick{};
        bool cancel_requested{};
    };
    std::array<Child,execution::working> slots{};
    Engine(const Market& m,Rules r,Parameters p,P& output,Metrics& data,RunStop& stop)
        :d(m,r,p),port(output),metrics(data),kill(stop) {}

    void fail() noexcept {failed=true;kill.fail();}
    void defer(auto e) noexcept {
        if (tail==pending.size()) return fail();
        pending[tail++]=e;
    }
    void orders_health(bool paused) noexcept {
        if (paused!=recovering) defer(FeedStatus{Channel::orders,paused ? Health::gap : Health::live,now});
        recovering=paused;
    }
    void refresh(bool epoch=false) noexcept {
        if constexpr (requires {port.service();}) orders_health(!port.connected());
        bool stale=!d.quote.bid || now<d.quote.received || now-d.quote.received>safety::stale;
        if (bbo_stale!=stale || (epoch && !stale)) {
            bbo_stale=stale;
            defer(FeedStatus{Channel::bbo,stale ? Health::stale : Health::live,now});
        }
        bool expired=false;
        if constexpr (requires {port.prepared(now);}) expired=!port.prepared(now);
        auto why=stopping ? Block::stopping : (recovering || expired) ? Block::recovering :
            kill.load(std::memory_order_relaxed) ? Block::risk :
            stale ? Block::stale : Block::none;
        if (d.status.reason!=why) {
            d.status.reason=why;
            defer(d.status);
        }
    }
    void initialize_position(const PositionBook& initial) noexcept {
        d.position=initial;
        opening_base=d.market.traits().perpetual ? 0 : initial.net;
    }
    Block check(const Order& o) const noexcept {
        if (!d.status.ready()) return d.status.reason;
        if (kill.load(std::memory_order_relaxed) || failed) return Block::risk;
        if (d.quote.received>now || d.quote.received<now-safety::stale) return Block::stale;
        if (order_error(d.market,o,d.rules,d.quote,now)) return Block::invalid;
        if constexpr (!P::shadow) {
            if (serial>=d.params.pool) return Block::capacity;
            if (d.active>=execution::active) return Block::risk;
            if (now<next) return Block::risk;
            using I=__int128_t;
            const I net=I(d.position.net)-opening_base;
            I exposure=o.side==Side::buy ? net : -net;
            exposure+=o.size;
            for (unsigned i=0;i<d.active;++i) {
                const auto& w=d.working[i];
                if (w.order.side==o.side) exposure+=w.order.size-w.filled;
            }
            I value;
            if (exposure>0 && (__builtin_mul_overflow(exposure,I(std::max(o.price,d.quote.ask)),&value) ||
                __builtin_mul_overflow(value,I(d.rules.contract),&value) ||
                value>I(execution::position_cap)*unit*unit)) return Block::risk;
        }
        return Block::none;
    }
    void place(const Plan& plan,Parent* parent=nullptr) noexcept {
        auto pid=parent ? parent->request.id : 0;
        auto order=materialize(plan.order,placeholder,pid);
        auto reason=check(order);
        decision=Clock::now();
        if (reason==Block::none) {
            if constexpr (!P::shadow) order.id=port.key(serial);
            reason=port.place(order,d.quote);
        }
        const bool rejected=reason!=Block::none && reason!=Block::unknown;
        if (tape.recorder) {
            Id id=rejected ? rejected_id(++rejections) : P::shadow ? 0 : serial+1;
            tape.child(id,order,reason,now);
        }
        if (rejected) {
            if (observing) ++metrics.rejected;
            defer(ExecEvent{ExecKind::reject,0,pid,State::rejected,0,0,0,0,0,std::int64_t(reason),0,false,true});
            if (parent) {
                parent->retry=now+safety::interval;
                if (reason==Block::invalid || reason==Block::capacity) {
                    parent->stop(Reason::failed);
                    defer(parent->event(ParentKind::done));
                }
            }
            return;
        }
        if (observing) ++metrics.orders;
        if constexpr (P::shadow) {
            if (parent) {
                ++parent->children;
                parent->slice=plan.slice;
                parent->retry=now+safety::interval;
            }
        } else {
            auto id=++serial;
            if (parent) parent->placed(id,plan);
            slots[d.active]={order};
            d.working[d.active++]={id,pid,plan.order,0,State::unknown};
            next=now+execution::interval;
            if constexpr (P::paper) defer(ExecEvent{ExecKind::ack,id,pid,State::accepted,0,0,0,0,0,0,0,false,false});
            if (reason==Block::unknown) orders_health(true);
            refresh();
        }
    }
    void cancel(Id id) noexcept {
        if constexpr (!P::shadow) for (unsigned i=0;i<d.active;++i) {
            auto& slot=slots[i];
            if (d.working[i].id!=id) continue;
            // A direct cancel must survive a disconnect just like a parent
            // cancellation. A terminal reconciliation removes the slot.
            slot.cancel_requested=true;
            if (!port.connected() || slot.canceled_on==port.generation() || ticks<slot.retry_tick) return;
            auto generation=port.generation();
            auto result=port.cancel(slot.order);
            if (result==Block::none || result==Block::unknown) {
                slot.canceled_on=generation;
                if (auto p=parents.find(slot.order.parent)) ++p->cancels;
            } else slot.retry_tick=ticks+1;
            if (result!=Block::none) {
                defer(ExecEvent{ExecKind::cancel_reject,id,slot.order.parent,slot.report.state,slot.report.filled,
                    0,0,slot.report.average,slot.report.fee,std::int64_t(result),0,false,result!=Block::unknown});
                if (result==Block::unknown) orders_health(true);
            }
            return;
        }
        defer(ExecEvent{ExecKind::cancel_reject,id,0,State::unknown,0,0,0,0,0,
                        std::int64_t(Block::invalid),0,false,true});
    }
    void report(unsigned i,const Report& current,std::int64_t update_ms) noexcept {
        auto& s=slots[i];
        auto& w=d.working[i];
        if (s.report.filled>current.filled || (current.state==s.report.state && current.filled==s.report.filled)) return;
        auto delta=execution_delta(s.report,current);
        if (current.filled>s.report.filled) {
            bool base=current.fee_ccy==std::string_view(d.market.base) && !d.market.traits().perpetual;
            if (!delta || (delta->fee && !base && current.fee_ccy!="USDT") ||
                !d.position.apply(w.order.side,*delta,d.rules.contract,base)) return fail();
        }
        std::int64_t code{};
        if constexpr (requires {port.error(s.order.id);}) code=port.error(s.order.id);
        const bool local=current.local_rejection!=Block::none;
        if (local) code=std::int64_t(current.local_rejection);
        auto kind=delta ? ExecKind::fill : current.state==State::rejected ? ExecKind::reject :
                  current.state==State::accepted ? ExecKind::ack : ExecKind::update;
        defer(ExecEvent{kind,w.id,w.parent,current.state,current.filled,delta ? delta->price : 0,
            delta ? delta->size : 0,current.average,current.fee,code,
            delta && current.fill_time ? current.fill_time : update_ms,delta && delta->derived,local});
        if (auto p=parents.find(w.parent)) {
            if (!p->update(w.id,s.report,current)) return fail();
            if (temporary(current.local_rejection)) p->retry=now+safety::interval;
            defer(p->event(p->phase==Phase::done ? ParentKind::done : ParentKind::progress));
        }
        s.report=current;
        w.filled=current.filled;
        w.state=current.state;
        if (terminal(current.state)) {
            port.settle(s.order,current);
            --d.active;
            s=slots[d.active];
            w=d.working[d.active];
        }
    }
    void collect() noexcept {
        if constexpr (!P::shadow) for (unsigned i=d.active;i>0;--i) {
            if constexpr (requires {port.take_cancel_error(Id{});}) {
                const auto& w=d.working[i-1];
                const auto& r=slots[i-1].report;
                if (auto code=port.take_cancel_error(w.id))
                    defer(ExecEvent{ExecKind::cancel_reject,w.id,w.parent,r.state,r.filled,0,0,
                                    r.average,r.fee,code,0,false,false});
            }
            auto* entry=port.find(slots[i-1].order.id);
            if (entry) report(i-1,entry->report,entry->update_ms);
        }
    }
    void intent(const Intent& item) noexcept {
        switch (item.op) {
        case Operation::place: place({Plan::place,item.child}); break;
        case Operation::cancel: cancel(item.id); break;
        case Operation::submit_parent:
            if (auto p=d.status.ready() ? parents.submit(item.parent,d.quote,d.rules,now) : nullptr)
                defer(p->event(ParentKind::accepted));
            else defer(ParentEvent{ParentKind::rejected,item.id,0,0,0,0,Phase::done,Reason::failed});
            break;
        case Operation::cancel_parent:
            if (auto p=parents.find(item.id);p && p->phase!=Phase::done) {
                p->stop(Reason::canceled);
                if (p->child) cancel(p->child); else defer(p->event(ParentKind::done));
            }
            break;
        }
    }
    void schedule() noexcept {
        bool halt=stopping || kill.load(std::memory_order_relaxed);
        for (auto& p:parents.all()) {
            if (p.phase==Phase::done) continue;
            if (halt) p.stop(Reason::canceled);
            auto before=p.phase;
            auto reason=p.reason;
            auto plan=p.plan(now,d.quote,d.rules,d.status.ready());
            if (p.phase==Phase::paused && (before!=Phase::paused || p.reason!=reason))
                defer(p.event(ParentKind::paused));
            if (p.phase==Phase::working && before==Phase::paused)
                defer(p.event(ParentKind::resumed));
            if (p.phase==Phase::done) defer(p.event(ParentKind::done));
            if (plan.action==Plan::cancel) cancel(p.child);
            else if (plan.action==Plan::place) place(plan,&p);
        }
        bool cancel_all=halt || (d.params.cancel_on_stale && bbo_stale);
        for (unsigned i=0;i<d.active;++i)
            if (cancel_all || slots[i].cancel_requested) cancel(d.working[i].id);
    }
    template<class T> void callback(const T& event,unsigned rows=0) noexcept {
        if (tape.recorder) tape.input(d,event,now);
        d.deliver(event,now,observing ? &metrics : nullptr,rows);
        if (tape.recorder) for (const auto& request:d.intents.values())
            tape.recorder->push(tape.index,Tag::intent,now,canonical(request));
        for (const auto& request:d.intents.values()) intent(request);
    }
    void drain() noexcept {
        collect();
        while (head<tail && !failed) {
            std::visit([this](const auto& e){callback(e);},pending[head++]);
            collect();
        }
        head=tail=0;
        if constexpr (requires {port.pump();}) port.pump();
    }
    void command(const Command& c,Time t) noexcept {
        now=t;
        if (c.kind==CommandKind::stop) kill.pause();
        if (c.kind==CommandKind::resume && !stopping && !failed) kill.resume();
        refresh();
        if (c.kind==CommandKind::submit) {
            ParentRequest p{c.id,c.algo,c.side,c.quantity,c.limit,c.display,now,
                now+std::chrono::milliseconds(c.duration_ms),c.slices,c.ticks,c.sweep};
            intent({Operation::submit_parent,c.id,{},p});
        } else if (c.kind==CommandKind::cancel) intent({Operation::cancel_parent,c.id,{},{}});
        defer(c);
        tick(now);
    }
    void tick(Time t) noexcept {
        ++ticks;
        now=t;
        refresh();
        collect();
        if (d.timer!=Time::max() && now>=d.timer) {
            // A queued expiration is irrevocable. Callbacks arm the next one.
            d.timer=Time::max();
            defer(Timer{});
        }
        drain();
        schedule();
        drain();
    }
    void quote(const Quote& q,Time t,Time read,Time prior,bool epoch=false) noexcept {
        now=t;
        d.quote=q;
        refresh(epoch);
        drain();
        decision={};
        callback(q);
        if (!parents.all().empty()) schedule();
        if (observing) {
            if (decision==Time{}) decision=Clock::now();
            auto elapsed=nanos(decision-read);
            auto idle=nanos(read-prior);
            metrics.latency.add(elapsed);
            if (minutes) minutes->add(read,elapsed);
            metrics.idle[(idle>=100000)+(idle>=1000000)+(idle>=10000000)+(idle>=100000000)].add(elapsed);
        }
        drain();
    }
};
} // namespace dt::strategy

#include "dualtrade/runner.hpp"
#include "dualtrade/builtin.hpp"
#include "replay_linux.hpp"
#include <thread>

namespace dt {
Fixed gross(Fixed price,Fixed size,Fixed contract) {
    using U=__uint128_t;
    U value;
    constexpr U scale=U(unit)*unit;
    if (price<=0 || size<0 || contract<=0 ||
        __builtin_mul_overflow(U(price)*size,U(contract),&value) || value>U(demo_cap)*scale)
        throw ApiError("invalid reservation");
    return Fixed((value+scale-1)/scale);
}

bool ProcessRisk::take(Fixed amount,Clock::time_point now) {
    using namespace std::chrono;
    const auto tick=duration_cast<nanoseconds>(now.time_since_epoch()).count();
    constexpr auto spacing=duration_cast<nanoseconds>(milliseconds(200)).count();
    auto next=next_ns_.load(std::memory_order_relaxed);
    if (amount<=0 || amount>demo_cap || tick<next || tick>INT64_MAX-spacing) return false;
    auto used=used_.load(std::memory_order_relaxed);
    do {
        if (used>demo_cap-amount) return false;
    } while (!used_.compare_exchange_weak(used,used+amount));
    if (next_ns_.compare_exchange_strong(next,tick+spacing)) return true;
    used_.fetch_sub(amount);
    return false;
}

bool RiskLane::flush() {
    while (pending_.size() && pending_.flush(queue_)) {}
    return !pending_.size();
}
bool RiskLane::admit(unsigned symbol,Fixed amount,Clock::time_point now) {
    if (open_.at(symbol) || !flush() || !queue_.writable() || !process_.take(amount,now)) return false;
    open_[symbol]=amount;
    // Only this producer can consume the free slot just observed.
    if (!queue_.try_push({symbol,amount,State::unknown})) std::terminate();
    return true;
}
void RiskLane::settle(unsigned symbol,Fixed retained,State state) {
    auto& held=open_.at(symbol);
    if (!held || retained<0 || retained>held || !terminal(state)) throw ApiError("invalid settlement");
    RiskReport report{symbol,retained-held,state};
    if (!flush() || !queue_.try_push(report)) {
        // At most one outstanding reservation per symbol and no new ones
        // until the entire prefix is published.
        if (!pending_.stage(report)) std::terminate();
    }
    process_.used_.fetch_sub(held-retained);
    held=0;
}

RiskSummary run_workers(std::span<const Symbol> symbols,const MultiOptions& opts,const WorkerTask& task) {
    if (!opts.workers || opts.workers>symbols.size() || symbols.size()>max_symbols ||
        !opts.sources || opts.sources>2 || !opts.ticks || (opts.latest_only && opts.sources!=2)) throw std::invalid_argument("invalid multi options");
    std::array<unsigned,max_symbols> weights{};
    for (unsigned i=0;i<symbols.size();++i) {
        const auto& s=symbols[i];
        if (!okx(s.market) || !s.weight) throw std::invalid_argument("expected OKX and positive weight");
        for (unsigned j=0;j<i;++j)
            if (s.market.same_instrument(symbols[j].market)) throw std::invalid_argument("duplicate symbol");
        weights[i]=s.weight;
    }
    const auto owners=assign_shards(weights,opts.workers);
    auto cpus=opts.pin ? profile::allowed_cpus(opts.workers) : std::vector<int>{};
    ProcessRisk risk;
    std::vector<std::unique_ptr<RiskLane>> lanes;
    std::vector<std::vector<unsigned>> work(opts.workers);
    std::vector<std::exception_ptr> errors(opts.workers);
    for (unsigned i=0;i<symbols.size();++i) work[owners[i]].push_back(i);
    for (unsigned i=0;i<opts.workers;++i) lanes.push_back(std::make_unique<RiskLane>(risk));
    RiskSummary summary;
    auto drain=[&] {
        for (auto& lane:lanes) {
            RiskReport r;
            while (lane->consume(r)) {
                if (r.state==State::unknown) ++summary.reservations;
                else ++summary.closed;
                summary.charged+=r.delta;
            }
        }
    };
    std::atomic<unsigned> completed{};
    std::vector<std::jthread> workers;
    workers.reserve(opts.workers);
    std::exception_ptr startup;
    try {
        for (unsigned i=0;i<opts.workers;++i) workers.emplace_back([&,i] {
            try {
                if (opts.pin) profile::pin(cpus[i]);
                task(i,work[i],*lanes[i]);
            } catch (...) {errors[i]=std::current_exception();}
            while (!lanes[i]->flush()) std::this_thread::yield();
            ++completed;
        });
    } catch (...) {startup=std::current_exception();}
    while (completed.load()<workers.size()) {
        drain();
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    workers.clear();
    drain();
    if (startup) std::rethrow_exception(startup);
    if (summary.charged!=risk.charged()) throw std::logic_error("missing risk reports");
    for (auto e:errors) if (e) std::rethrow_exception(e);
    return summary;
}

void Reconcile::read(const Market& market,const Keys& keys,std::int64_t offset,Transport& http) {
    auto get=[&](Action action,const Order& order) {
        auto request=sign(market,keys,action,order,now_ms()+offset);
        if (request.method!="GET") throw ApiError("expected read-only reconciliation");
        return http.send(request);
    };
    pending=get(Action::pending,{});
    replies.clear();
    for (auto& order:active) replies.push_back(get(Action::query,order));
}
void RecoveryGate::disconnect() {
    ++generation_;
    subscribed_=false;
    gateway_.recovery_required_=true;
}
Reconcile RecoveryGate::subscribed() {
    subscribed_=true;
    gateway_.recovery_required_=true;
    return {++generation_,gateway_.orders_.active(),{},{}};
}
bool RecoveryGate::complete(const Reconcile& batch) {
    if (!current(batch)) return false;
    ++generation_;
    if (batch.active.size()!=batch.replies.size()) throw ApiError("incomplete reconciliation");
    const auto& market=gateway_.api_.market;
    auto& oms=gateway_.orders_;
    apply_pending(market,oms,batch.pending,{});
    for (unsigned i=0;i<batch.active.size();++i) {
        const auto& order=batch.active[i];
        auto report=parse_report(market,Action::query,order,batch.replies[i]);
        auto known=oms.at(order.id).report;
        if (terminal(known.state)) continue;
        if (report.state==State::unknown || report.state==State::accepted || report.filled<known.filled)
            throw ApiError("inconclusive reconciliation");
        oms.apply(order,report);
    }
    for (const auto& o:oms.active())
        if (oms.at(o.id).report.state==State::unknown) throw ApiError("unresolved order");
    gateway_.recovery_required_=false;
    return true;
}
bool DemoCycle::quote(WsOrders& ws,const Quote& q) {
    if (attempted_ || !gate.ready() || !ws.ready() || gateway_.orders_.active_size()) return false;
    const auto& rules=gateway_.rules_;
    auto order=sample_order(gateway_.api_.market,rules,q,id_);
    if (!risk_.admit(index_,gross(order.price,order.size,rules.contract),Clock::now())) return false;
    attempted_=true;
    ws.place(order,q);
    return true;
}
void DemoCycle::reconcile(WsOrders& ws) {
    if (!attempted_ || closed_) return;
    const auto* entry=gateway_.orders_.find(id_);
    if (!entry) return;
    auto report=entry->report;
    if (terminal(report.state)) {
        risk_.settle(index_,gross(entry->order.price,report.filled,gateway_.rules_.contract),report.state);
        closed_=true;
    } else if ((report.state==State::live || report.state==State::partial) && !cancel_sent_ &&
               gate.ready() && ws.ready()) {
        cancel_sent_=true;
        ws.cancel(id_);
    }
}
} // namespace dt

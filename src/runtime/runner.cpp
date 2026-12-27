#include <dualtrade/runtime/workers.hpp>
#include "affinity.hpp"
#include <thread>

namespace dt {
RiskSummary run_workers(std::span<const Symbol> symbols,const MultiOptions& opts,const WorkerTask& task) {
    if (!opts.workers || opts.workers>symbols.size() || symbols.size()>max_symbols ||
        !opts.sources || opts.sources>2 || !opts.ticks) throw std::invalid_argument("invalid multi options");
    std::array<unsigned,max_symbols> weights{};
    for (unsigned i=0;i<symbols.size();++i) {
        const auto& s=symbols[i];
        if (!s.weight) throw std::invalid_argument("expected positive weight");
        for (unsigned j=0;j<i;++j)
            if (s.market.same_instrument(symbols[j].market)) throw std::invalid_argument("duplicate symbol");
        weights[i]=s.weight;
    }
    const auto owners=assign_shards(weights,opts.workers);
    auto cpus=opts.pin || !opts.cpus.empty()
        ? profile::select_cpus(profile::affinity(),opts.workers,opts.cpus) : std::vector<int>{};
    ProcessRisk risk;
    std::vector<std::unique_ptr<RiskLane>> lanes;
    std::vector<std::vector<unsigned>> work(opts.workers);
    std::vector<std::exception_ptr> errors(opts.workers);
    for (unsigned i=0;i<symbols.size();++i) work[owners[i]].push_back(i);
    for (unsigned i=0;i<opts.workers;++i) lanes.push_back(std::make_unique<RiskLane>(risk,opts.split_credit));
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
                if (!cpus.empty()) profile::pin(cpus[i]);
                task(i,work[i],*lanes[i]);
            } catch (...) {errors[i]=std::current_exception();}
            while (!lanes[i]->flush()) std::this_thread::yield();
            lanes[i]->release_credit();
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

} // namespace dt

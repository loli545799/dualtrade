// Offline workload. Link only the core library; no credentials or sockets.
#include "simulation/replay_workload.hpp"
#include "replay_linux.hpp"
#include "dualtrade/dispatch.hpp"
#include <algorithm>
#include <charconv>
#include <iostream>
#include <latch>
#include <thread>

namespace {
using namespace dt;
using namespace std::chrono;
using namespace dt::workload;
constexpr unsigned stop = ~0u;
constexpr unsigned consume_limit = 8;
// Match 128 ring slots + one executing task when using an 8-slot ring.
constexpr unsigned max_pending = 128 + 1 - 8 - consume_limit;
// 40% on symbol 0, 20% on symbol 3, 4% on each of the other ten.
constexpr std::array<unsigned,25> hot_cycle{
    0,3,1,0,2, 0,3,4,0,5, 0,3,6,0,7, 0,3,8,0,9, 0,3,10,0,11
};
struct Options {
    bool reserve=true, pin=false, perf=false, hot=false, balance=false, batch=false;
    unsigned burst=1, stall_us=0, pending=0;
    unsigned symbol(unsigned j) const { return hot ? hot_cycle[j%hot_cycle.size()] : j%symbols; }
};

struct Entry { Input input; unsigned logical; };

struct Task { unsigned index; Clock::time_point scheduled; };
template<unsigned capacity> struct alignas(64) Worker {
    SpscRing<Task, capacity> ring;
    std::vector<std::int64_t> wait, service, total;
    Clock::time_point finished{};
    unsigned stalls{}, drains{};
    std::exception_ptr error;
    void reserve(unsigned n) {
        wait.reserve(n);
        service.reserve(n);
        total.reserve(n);
    }
};

void print_stats(const char* label, std::vector<std::int64_t>& data) {
    std::sort(data.begin(),data.end());
    auto q=[&](std::size_t permille){ return data[(data.size()*permille+999)/1000-1]; };
    std::cout << ' ' << label << "_p50_ns=" << q(500) << ' ' << label << "_p99_ns=" << q(990)
              << ' ' << label << "_p999_ns=" << q(999) << ' ' << label << "_max_ns=" << data.back();
}

template<unsigned capacity>
void replay(unsigned workers, unsigned n, unsigned rate, const Options& opts) {
    using Shard = Worker<capacity>;
    const auto [reserve,pin,perf,hot,balance,batch,burst,stall_us,pending]=opts;
    if (pending && !batch) throw std::invalid_argument("--pending requires --batch");
    const auto pending_limit=pending ? pending : 8u;
    if (perf && (workers || rate))
        throw std::invalid_argument("--perf requires direct unpaced replay (workers=0, rate=0)");
    if ((!workers && batch) || (workers<2 && (balance || stall_us)) || (!rate && burst>1))
        throw std::invalid_argument("batch needs workers, balance/stall need >=2 workers, burst needs rate");
    const auto cpus=pin ? profile::allowed_cpus(workers+1) : std::vector<int>{};
    const unsigned shards=std::max(workers,1u);
    std::array<unsigned,symbols> owners{}, weights{}, per_symbol{}, seen{};
    for (unsigned i=0; i<symbols; ++i) owners[i]=i%shards;
    if (balance) {
        if (hot) for (auto sym:hot_cycle) ++weights[sym];
        else weights.fill(1);
        owners=assign_shards(weights,shards);
    }
    std::vector<unsigned> loads(shards);
    for (unsigned j=0; j<n; ++j) {
        const auto sym=opts.symbol(j);
        ++per_symbol[sym];
        ++loads[owners[sym]];
    }
    std::vector<std::unique_ptr<Instrument>> instruments;
    for (unsigned i=0; i<symbols; ++i) {
        auto inst=std::make_unique<Instrument>(i);
        if (reserve) inst->engine.reserve_orders(warmup/symbols+per_symbol[i],1);
        instruments.push_back(std::move(inst));
    }
    for (unsigned i=0; i<warmup; ++i) {
        auto& inst=*instruments[i%symbols];
        inst.process(generate(inst.market,i),i);
    }
    std::vector<Entry> tape;
    tape.reserve(n);
    for (unsigned j=0; j<n; ++j) {
        const unsigned sym=opts.symbol(j);
        const unsigned logical=warmup+(seen[sym]++)*symbols+sym;
        tape.push_back({generate(instruments[sym]->market,logical),logical});
    }

    std::vector<Shard> pool(shards);
    for (unsigned j=0; j<shards; ++j) pool[j].reserve(loads[j]);
    auto execute=[&](Shard& w, Task task) {
        const auto begin=Clock::now();
        const auto& [input,i]=tape[task.index];
        instruments[i%symbols]->process(input,i);
        w.finished=Clock::now();
        w.wait.push_back(duration_cast<nanoseconds>(begin-task.scheduled).count());
        w.service.push_back(duration_cast<nanoseconds>(w.finished-begin).count());
        w.total.push_back(duration_cast<nanoseconds>(w.finished-task.scheduled).count());
    };
    std::atomic<bool> failed{};
    std::latch ready(workers);
    std::vector<std::jthread> threads;
    for (unsigned j=0; j<workers; ++j) {
        threads.emplace_back([&,j](std::stop_token token) {
            auto& w=pool[j];
            bool started=false;
            try {
                if (pin) profile::pin(cpus[j+1]);
                started=true;
                ready.count_down();
                std::array<Task,consume_limit> local{};
                for (;;) {
                    const auto count=batch ? w.ring.try_pop_bulk(local) : std::size_t(w.ring.try_pop(local[0]));
                    if (!count) {
                        if (token.stop_requested() || failed.load(std::memory_order_relaxed)) return;
                        std::this_thread::yield();
                        continue;
                    }
                    if (local.front().index!=stop) ++w.drains;
                    for (std::size_t pos=0; pos<count; ++pos) {
                        const auto& task=local[pos];
                        if (task.index==stop) return;
                        if (stall_us && !j && w.stalls<9 && task.index >= n*(w.stalls+1)/10) {
                            ++w.stalls;
                            std::this_thread::sleep_for(microseconds(stall_us));
                        }
                        execute(w,task);
                    }
                }
            } catch (...) {
                w.error=std::current_exception();
                failed.store(true,std::memory_order_relaxed);
                if (!started) ready.count_down();
            }
        });
    }
    unsigned blocked=0;
    BufferedDispatcher<Task,capacity,max_pending> publisher(pending_limit);
    if (batch) for (auto& w:pool) publisher.attach(w.ring);
    auto send=[&](Shard& w, Task task) {
        if (w.ring.try_push(task)) return;
        if (task.index!=stop) ++blocked;
        while (!w.ring.try_push(task)) {
            if (failed.load(std::memory_order_relaxed)) return;
            std::this_thread::yield();
        }
    };
    ready.wait();
    if (pin) profile::pin(cpus.front());
    profile::Counters counters;
    if (perf) counters.start();
    const auto start=Clock::now();
    for (unsigned j=0; j<n && !failed.load(std::memory_order_relaxed); ++j) {
        // At a fixed offered rate, never shift a missed release into the future.
        // Both producer lateness and time blocked on a full ring count toward p99.
        const auto due = rate ? start+nanoseconds((j-j%burst)*1'000'000'000LL/rate) : Clock::now();
        if (rate) while (Clock::now()<due) {
            if (failed.load(std::memory_order_relaxed)) break;
            if (!publisher.queued() || !publisher.flush()) std::this_thread::yield();
        }
        const unsigned lane=owners[opts.symbol(j)];
        const Task task{j,due};
        if (batch) {
            if (!publisher.try_stage(lane,task)) {
                ++blocked;
                do {
                    if (failed.load(std::memory_order_relaxed)) break;
                    if (!publisher.flush()) std::this_thread::yield();
                } while (!publisher.try_stage(lane,task));
                if (failed.load(std::memory_order_relaxed)) break;
            }
            // Only coalesce ready work. Never wait for another arrival.
            if ((j+1)%24==0 || (rate && (j+1)%burst==0)) publisher.flush();
        } else if (workers) send(pool[lane],task);
        else execute(pool[lane],task);
    }
    while (publisher.queued() && !failed.load(std::memory_order_relaxed))
        if (!publisher.flush()) std::this_thread::yield();
    const auto counts = perf ? counters.finish() : profile::Counters::Result{};
    if (workers) for (auto& w:pool) send(w,{stop,{}});
    for (auto& t:threads) t.join();

    Shard all;
    all.reserve(n);
    std::vector<std::int64_t> peers;
    for (auto& w:pool) {
        if (w.error) std::rethrow_exception(w.error);
        all.finished=std::max(all.finished,w.finished);
        all.drains+=w.drains;
        all.wait.insert(all.wait.end(),w.wait.begin(),w.wait.end());
        all.service.insert(all.service.end(),w.service.begin(),w.service.end());
        all.total.insert(all.total.end(),w.total.begin(),w.total.end());
        if (&w!=pool.data()) peers.insert(peers.end(),w.total.begin(),w.total.end());
    }
    if (all.total.size()!=n) throw std::runtime_error("lost events");
    std::uint64_t hash=0;
    for (const auto& inst:instruments) hash=hash*31+inst->hash;
    auto seconds=duration<double>(all.finished-start).count();
    std::cout << "REPLAY symbols=" << symbols << " workers=" << workers << " events=" << n
              << " rate=" << rate << " slots=" << (workers ? capacity : 0) << " reserve=" << reserve
              << " events_s=" << static_cast<std::uint64_t>(n/seconds)
              << " pinned=" << pin << " blocked=" << blocked << " hash=" << hash;
    std::cout << " hot=" << hot << " balance=" << balance << " batch=" << batch
              << " burst=" << burst << " stall_us=" << stall_us << " stalls=" << pool[0].stalls
              << " max_lane=" << *std::max_element(loads.begin(),loads.end())
              << " pending_limit=" << (batch ? pending_limit : 0) << " peak_pending=" << publisher.peak()
              << " local_limit=" << (batch ? consume_limit : 1) << " drains=" << all.drains
              << " commits=" << (batch ? publisher.commits() : (workers ? n : 0));
    if (!peers.empty()) print_stats("peers",peers);
    if (perf) std::cout << " cycles=" << counts.cycles << " instructions=" << counts.instructions
                        << " branch_misses=" << counts.branch_misses << " cache_misses=" << counts.cache_misses
                        << " pmu_ns=" << counts.running_ns;
    print_stats("wait",all.wait);
    print_stats("service",all.service);
    print_stats("total",all.total);
    std::cout << '\n';
}
unsigned arg(std::string_view text, unsigned low, unsigned high) {
    unsigned value{};
    const auto end=text.data()+text.size();
    auto r=std::from_chars(text.data(),end,value);
    if (r.ec!=std::errc{} || r.ptr!=end || value<low || value>high)
        throw std::invalid_argument("invalid replay argument");
    return value;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc<4)
        throw std::invalid_argument("usage: replay WORKERS EVENTS RATE [8|128] [--grow] [--pin] [--perf] [--hot] [--balance] [--batch [--pending N]] [--burst N] [--stall-us N]");
    const auto workers=arg(argv[1],0,4), events=arg(argv[2],1000,240000), rate=arg(argv[3],0,10000000);
    int pos=4;
    unsigned slots=128;
    if (pos<argc && !std::string_view(argv[pos]).starts_with("--")) slots=arg(argv[pos++],8,128);
    Options opts;
    for (;pos<argc;++pos) {
        const std::string_view flag(argv[pos]);
        if (flag=="--grow" && opts.reserve) opts.reserve=false;
        else if (flag=="--pin" && !opts.pin) opts.pin=true;
        else if (flag=="--perf" && !opts.perf) opts.perf=true;
        else if (flag=="--hot" && !opts.hot) opts.hot=true;
        else if (flag=="--balance" && !opts.balance) opts.balance=true;
        else if (flag=="--batch" && !opts.batch) opts.batch=true;
        else if (flag=="--pending" && !opts.pending && pos+1<argc) opts.pending=arg(argv[++pos],1,max_pending);
        else if (flag=="--burst" && opts.burst==1 && pos+1<argc) opts.burst=arg(argv[++pos],2,1024);
        else if (flag=="--stall-us" && !opts.stall_us && pos+1<argc) opts.stall_us=arg(argv[++pos],1,100000);
        else throw std::invalid_argument("unknown or duplicate replay flag");
    }
    if (slots==8) replay<8>(workers,events,rate,opts);
    else if (slots==128) replay<128>(workers,events,rate,opts);
    else throw std::invalid_argument("queue capacity must be 8 or 128");
} catch (const std::exception& e) {
    std::cerr<<"replay failed: "<<e.what()<<'\n';
    return 1;
}

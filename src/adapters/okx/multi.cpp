#include "dualtrade/runner.hpp"
#include "dualtrade/builtin.hpp"
#include "dualtrade/journal.hpp"
#include "close_session.hpp"
#include "runtime/affinity.hpp"
#include "shadow.hpp"
#include <boost/asio/thread_pool.hpp>
#include <iostream>
#include <filesystem>
#include <mutex>
#include <syncstream>

namespace dt {
namespace {
using namespace okstream;
// The live OMS never leaves its executor. REST work uses snapshots and
// independently owned HTTPS sessions, including the final cancellation.
struct Instrument {
    const Market& market;
    const Keys* keys;
    unsigned lane,limit,ticks{};
    Group sockets;
    Quotes quotes;
    LatencyLog latency;
    asio::thread_pool* background;
    std::unique_ptr<Https> http;
    std::unique_ptr<Gateway> gateway;
    std::unique_ptr<DemoCycle> cycle;
    std::unique_ptr<WsOrders> router;
    Channel* channel{};
    SessionClose cleanup;
    // Only the serial REST executor touches this flag. A late GET can be
    // throttled after the owning group has already scheduled its cleanup.
    std::shared_ptr<bool> rest_limited;
    WsHooks hooks;
    std::mutex& journal_lock;
    std::string id;
    Clock::time_point last_send{};

    Instrument(Context& ctx,asio::thread_pool* pool,const Symbol& symbol,unsigned index,
               const MultiOptions& options,unsigned owner,RiskLane& risk,const Keys* demo,std::mutex& lock)
        :market(symbol.market),keys(demo),lane(owner),limit(options.ticks),sockets(ctx,market),
         quotes(sockets,market,options.sources,4,[this](const Quote& q,auto read){
             ++ticks;
             if (!keys) return ticks<limit;
             if (router && cycle->gate.ready() && !cycle->attempted())
                 router->on_quote(hooks,q,read,latency);
             return !cycle->closed();
         },true),background(pool),journal_lock(lock) {
        if (!keys) return;
        http=std::make_unique<Https>(market);
        gateway=std::make_unique<Gateway>(PublicApi(market,*http),*keys);
        if (gateway->prepare().inst_id_code<=0) throw ApiError("missing demo instrument code");
        gateway->sync_orders({});
        if (gateway->orders().active_size()) throw ApiError("existing dualtrade orders, inspect before multi");
        gateway->orders().reserve(gateway->orders().size()+1,1);
        {
            std::lock_guard guard(journal_lock);
            constexpr auto path="demo.journal";
            Journal journal(market,path);
            if (std::filesystem::exists(path) && !journal.unresolved().empty())
                throw ApiError("unresolved journal IDs, inspect before multi");
            id=journal.reserve(1).front();
        }
        cycle=std::make_unique<DemoCycle>(*gateway,risk,index,ClientId(id));
        rest_limited=std::make_shared<bool>(false);
        cleanup.attach(sockets,*cycle,*background,[m=market,k=*keys,limited=rest_limited](const CloseOrder& plan) {
            if (std::exchange(*limited,false)) throw Throttled("cleanup delayed after REST throttling");
            Https connection(m);
            return SessionClose::run(plan,{m,connection},k);
        },true);
        hooks.quote=[this](WsOrders& ws,const Quote& q){if (cycle->quote(ws,q)) arm();};
        channel=&sockets.add("/ws/v5/private",subscribe(market,"orders"),[this](auto msg,auto){
            bool ready=router->ready();
            if (router->try_receive(msg,hooks)==WireStatus::malformed) return Flow::malformed;
            if (!ready && router->ready()) sync();
            cycle->reconcile(*router);
            arm();
            return keep(!cycle->closed() || router->outstanding() || !cycle->gate.ready());
        },keys);
        channel->offset_ms=gateway->clock_offset();
        channel->retries=4;
        channel->opened=[this]{
            router=std::make_unique<WsOrders>(*gateway,channel->queue(),[this](bool idle){
                last_send=Clock::now();
                if (idle) sockets.write_next(*channel);
            });
        };
        channel->dropped=[this]{
            sockets.watchdog.cancel();
            cycle->gate.disconnect();
            router.reset();
            last_send={};
            std::osyncstream(std::cerr)<<market.symbol<<" PAUSED private WS lost, reconnecting\n";
            return Merge::more;
        };
    }

    void arm() {
        auto due=router->next_deadline();
        if (last_send!=Clock::time_point{} && !cycle->closed())
            due=std::min(due,last_send+WsRequests::timeout);
        sockets.watchdog.expires_at(due);
        if (due==Clock::time_point::max()) return;
        sockets.watchdog.async_wait([this,due](auto ec){
            if (!ec && sockets.watchdog.expiry()==due)
                sockets.fail(*channel,std::make_exception_ptr(ApiError("private response timeout")));
        });
    }
    void sync() {
        auto batch=cycle->gate.subscribed();
        auto& io=sockets.ctx.io;
        // Keep io.run() alive through the final post, even on timeout.
        asio::post(*background,[this,guard=asio::make_work_guard(io),batch=std::move(batch),
                                m=market,k=*keys,offset=gateway->clock_offset(),limited=rest_limited]() mutable {
            std::exception_ptr error;
            try {
                if (*limited) throw Throttled("REST reconciliation paused");
                Https reads(m);
                batch.read(m,k,offset,reads);
            } catch (...) {
                error=std::current_exception();
                if (throttled(error)) *limited=true;
            }
            asio::post(guard.get_executor(),[this,batch=std::move(batch),error]{
                if (sockets.stopped || !cycle->gate.current(batch)) return;
                try {
                    if (error) std::rethrow_exception(error);
                    if (!cycle->gate.complete(batch)) return;
                    if (!cycle->attempted() && gateway->orders().active_size())
                        throw ApiError("unexpected working orders");
                    cycle->reconcile(*router);
                    if (cycle->closed()) sockets.stop();
                    else arm();
                } catch (...) {
                    cycle->gate.disconnect();
                    std::osyncstream(std::cerr)<<market.symbol<<" PAUSED reconciliation failed, inspect journal\n";
                    sockets.stop(std::current_exception());
                }
            });
        });
    }
    void finish() {
        quotes.print();
        std::osyncstream out(std::cout);
        out<<"SYMBOL "<<market.symbol<<" worker="<<lane<<" ticks="<<ticks<<" buffered="<<quotes.pair.buffered();
        if (!keys) {
            out<<'\n';
            if (sockets.failure) std::rethrow_exception(sockets.failure);
            if (ticks<limit) throw ApiError("public multi timed out");
            return;
        }
        auto cleanup_error=cleanup.finish(*cycle);
        auto entry=gateway->orders().find(id);
        auto state=entry ? name(entry->report.state) : std::string_view("unused");
        auto filled=entry ? entry->report.filled : 0;
        if (entry && !terminal(entry->report.state)) {
            state="unknown";
            std::osyncstream(std::cerr)<<market.symbol<<" UNRESOLVED id="<<id
                <<" last_state="<<name(entry->report.state)<<" retained risk, inspect demo orders\n";
        }
        {
            std::lock_guard guard(journal_lock);
            Journal(market).record(id,state,filled);
        }
        out<<" id="<<id<<" status="<<state<<" filled="<<format(filled)<<'\n';
        latency.print(out,market.symbol);
        if (cleanup_error) std::rethrow_exception(cleanup_error);
        const bool confirmed=cycle->closed() && entry && entry->report.state==State::canceled && !filled;
        if (confirmed && cancel_uncertain(sockets.failure)) return;
        if (sockets.failure) std::rethrow_exception(sockets.failure);
        if (!confirmed || !cycle->gate.ready())
            throw ApiError("multi incomplete or filled, inspect demo orders and positions");
    }
};
} // namespace

void run_multi(std::span<const Symbol> symbols,const MultiOptions& opts,const Keys* demo) {
    if (opts.shadow) {
        if (demo) throw std::invalid_argument("--shadow requires public multi");
        return profile::run_shadow(symbols,opts);
    }
    if (opts.seconds || opts.sample_frames) throw std::invalid_argument("expected shadow mode");
    for (const auto& s:symbols) require_okx_session(s.market);
    if (demo) for (const auto& s:symbols)
        if (s.market.live_data()) throw std::invalid_argument("live data cannot submit orders");
    std::mutex journal_lock; // Startup/shutdown only. Journal uses nonblocking exclusive flock.
    auto options=opts;
    options.pin=opts.pin || !opts.cpus.empty();
    cpu_set_t helpers{};
    if (options.pin) {
        auto original=profile::affinity();
        options.cpus=profile::select_cpus(original,opts.workers,opts.cpus);
        helpers=profile::helper_mask(original,options.cpus);
    }
    auto summary=run_workers(symbols,options,[&](unsigned lane,auto ids,RiskLane& risk){
        if (options.pin) std::osyncstream(std::cout)<<"PIN worker="<<lane<<" cpu="<<::sched_getcpu()<<'\n';
        Context ctx;
        std::vector<std::unique_ptr<Instrument>> instruments;
        std::unique_ptr<asio::thread_pool> background;
        if (demo) {
            background=std::make_unique<asio::thread_pool>(1);
            // Threads inherit their creator's mask. A REST helper must not
            // accidentally inherit a pinned executor's single CPU.
            if (options.pin) {
                std::packaged_task<void()> init([helpers]{profile::bind_mask(helpers);});
                auto ready=init.get_future();
                asio::post(*background,[job=std::move(init)]() mutable {job();});
                ready.get();
            }
        }
        std::exception_ptr failure;
        try {
            for (auto i:ids)
                instruments.push_back(std::make_unique<Instrument>(ctx,background.get(),symbols[i],i,opts,
                                                                   lane,risk,demo,journal_lock));
            auto until=Clock::now()+60s;
            for (auto& instrument:instruments) instrument->sockets.start(until);
            ctx.io.run();
        } catch (...) {failure=std::current_exception();}
        // Also cover exceptions escaping io.run() before a normal Group::stop.
        for (auto& instrument:instruments) instrument->sockets.stop(failure);
        if (background) background->join();
        for (auto& instrument:instruments) {
            try {instrument->finish();}
            catch (...) {if (!failure) failure=std::current_exception();}
        }
        if (failure) std::rethrow_exception(failure);
    });
    std::cout<<"MULTI symbols="<<symbols.size()<<" workers="<<opts.workers<<" pinned="<<options.pin
             <<" sources="<<opts.sources<<" latest_only="<<(opts.sources==2)<<" demo="<<(demo!=nullptr)<<" admitted="<<summary.reservations
             <<" closed="<<summary.closed<<" charged_usdt="<<format(summary.charged)<<'\n';
}
} // namespace dt

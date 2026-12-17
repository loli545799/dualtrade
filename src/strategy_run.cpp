#include "strategy_run.hpp"
#include "strategy_engine.hpp"
#include "paper_port.hpp"
#include "okx_group.hpp"
#include <iostream>
#include <syncstream>
#include <ctime>
#include <mutex>

namespace dt::strategy {
namespace {
namespace net=okstream;
namespace asio=boost::asio;
using namespace std::chrono_literals;
using net::Flow;
struct Session {
    std::atomic<bool> abort{},kill{};
    std::atomic<unsigned> ready{};
    std::atomic<Time> start{Time::max()};
    std::mutex lock;
    Time launch{};
    bool acquire() {
        std::lock_guard guard(lock);
        auto now=Clock::now();
        if (now<launch) return false;
        launch=now+450ms;
        return true;
    }
};
double cpu() {
    timespec value{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID,&value);
    return value.tv_sec+value.tv_nsec*1e-9;
}

template<Strategy S,class Port> struct Feed {
    const Market& market;
    Session& session;
    profile::FrameWindow& window;
    net::Group sockets;
    Port port;
    Engine<S,Port> engine;
    Twin<Quote> bbo;
    Twin<BookPacket,16> books;
    Twin<Trade> prints;
    BookPacket packet{};
    std::array<TradeTape,2> tape;
    std::array<bool,6> seen{};
    static constexpr bool depth=Books<S> || Port::paper;
    static constexpr bool trades=Trades<S> || Port::paper;

    Feed(net::Context& ctx,const Market& m,Rules r,const Options& o,Session& shared,
         profile::FrameWindow& prior,Metrics& stats)
        :market(m),session(shared),window(prior),sockets(ctx,m),port(m,r),
         engine(m,r,o.params,port,stats,shared.kill),bbo(o.lanes.sources),
         books(depth ? o.lanes.sources : 1),prints(trades ? o.lanes.sources : 1),
         tape{TradeTape(m),TradeTape(m)} {
        for (unsigned i=0;i<o.lanes.sources;++i) {
            add(i,0,m.ws_path(),m.subscription());
            if constexpr (depth) add(i,1,m.ws_path(),net::subscribe(m,"books"));
            if constexpr (trades) add(i,2,"/ws/v5/business",net::subscribe(m,"trades-all"));
        }
        sockets.after_stop=[this](auto error){if (error) session.abort=true;};
    }
    void add(unsigned i,unsigned kind,std::string path,std::string sub) {
        sockets.add(path,sub,[this,i,kind](auto msg,Time t0) {
            auto status=kind==0 ? quote(i,msg,t0) : kind==1 ? book(i,msg,t0) : trade(i,msg,t0);
            auto done=Clock::now();
            if (status==WireStatus::ok) {
                auto& flag=seen[i*3+kind];
                if (!flag) {flag=true;++session.ready;}
            }
            window.finish(t0,done,kind==1 && status==WireStatus::ok);
            if (status==WireStatus::malformed || status==WireStatus::gap) {
                engine.now=done;
                engine.defer(FeedStatus{Channel(kind),Health::gap,done});
                engine.stopping=true;
                engine.tick(done);
                std::osyncstream(std::cerr)<<"FEED_ERROR "<<market.symbol<<" channel="<<kind
                    <<" status="<<int(status)<<" prefix="<<msg.substr(0,160)<<'\n';
                return Flow::gap;
            }
            return Flow::more;
        });
    }
    WireStatus quote(unsigned i,std::string_view msg,Time t0) {
        Quote q;
        auto result=try_quote(market,msg,q);
        if (result!=WireStatus::ok) return result;
        auto epochs=bbo.epochs();
        bbo.accept(i,q.sequence,{},false,t0,q,[&](const Quote& value,Time read) {
            if (bbo.epochs()!=epochs) {
                ++engine.metrics.epochs;
                engine.defer(FeedStatus{Channel::bbo,Health::resync,value.received});
            }
            if (engine.observing) {
                engine.metrics.contention.quote(window,read);
                engine.quote(value,value.received,read,window.end);
            } else engine.d.quote=value;
            return true;
        });
        return result;
    }
    WireStatus book(unsigned i,std::string_view msg,Time t0) {
        auto result=decode_book(market,msg,packet,t0);
        if (result!=WireStatus::ok) return result;
        auto merged=books.accept(i,packet.next,packet.snapshot ? std::nullopt :
            std::optional<std::uint64_t>(packet.prev),packet.snapshot,t0,packet,[&](const BookPacket& p,Time read) {
                engine.tape.levels(p.view(market));
                auto event=engine.d.book.try_levels(p.view(market));
                if (event==BookEvent::gap || event==BookEvent::malformed) return false;
                if (event==BookEvent::heartbeat) return true;
                if constexpr (Port::paper) port.on_book(engine.d.book,event);
                if (engine.observing) {
                    engine.now=Clock::now();
                    engine.callback(event,p.na+p.nb);
                    engine.drain();
                    auto& stats=engine.metrics.contention;
                    stats.depth.add(nanos(Clock::now()-read));
                    stats.bytes.add(msg.size());
                }
                return true;
            });
        return merged==Merge::more ? result : WireStatus::gap;
    }
    WireStatus trade(unsigned i,std::string_view msg,Time) {
        std::span<const Trade> batch;
        auto status=tape[i].try_apply(msg,batch);
        if (status!=WireStatus::ok) return status;
        for (const auto& t:batch) {
            auto result=prints.accept(i,t.id,{},false,Clock::now(),t,[&](const Trade& row,Time) {
                if (engine.observing) {
                    engine.now=Clock::now();
                    if constexpr (Port::paper) port.on_trade(row);
                    engine.collect();
                    engine.callback(row);
                    engine.drain();
                }
                return true;
            });
            if (result!=Merge::more) return WireStatus::gap;
        }
        return status;
    }
};

template<Strategy S,class Port> void observe(std::span<const Symbol> symbols,const Options& o) {
    using F=Feed<S,Port>;
    Session session;
    const auto expected=symbols.size()*o.lanes.sources*(1+F::depth+F::trades);
    std::vector<Metrics> stats(symbols.size());
    run_workers(symbols,o.lanes,[&](unsigned lane,auto ids,RiskLane&) {
        net::Context ctx;
        profile::FrameWindow window;
        std::unique_ptr<Recorder> recorder;
        std::vector<std::unique_ptr<F>> feeds;
        std::vector<std::pair<net::Group*,net::Channel*>> channels;
        try {
            if (!o.record.empty()) recorder=std::make_unique<Recorder>(o.record,lane);
            for (auto id:ids) {
                auto& m=symbols[id].market;
                Https http(m);
                auto r=PublicApi(m,http).rules();
                auto& f=*feeds.emplace_back(std::make_unique<F>(ctx,m,r,o,session,window,stats[id]));
                if (recorder) {
                    f.engine.tape={recorder.get(),id};
                    f.engine.tape.setup(m,r,o.params);
                }
                for (auto& ch:f.sockets.channels) channels.emplace_back(&f.sockets,ch.get());
            }
            auto startup=Clock::now()+std::chrono::seconds(expected+60);
            Time stop=Time::max();
            auto before=cpu();
            std::size_t next=0;
            while (!session.abort) {
                auto now=Clock::now();
                if (stop==Time::max()) {
                    if (now>=startup) throw ApiError("strategy subscriptions timed out");
                    if (next<channels.size() && session.acquire()) {
                        auto [group,ch]=channels[next++];
                        group->launch(*ch);
                    }
                    if (session.ready==expected) {
                        Time empty=Time::max();
                        session.start.compare_exchange_strong(empty,now+1s);
                        if (now>=session.start.load()) {
                            stop=session.start.load()+std::chrono::seconds(o.lanes.seconds);
                            for (auto& f:feeds) f->engine.observing=true;
                            before=cpu();
                            std::osyncstream(std::cout)<<"START worker="<<lane<<" cpu="<<sched_getcpu()
                                <<" channels="<<channels.size()<<std::endl;
                        }
                    }
                }
                if (now>=stop) break;
                ctx.io.restart();
                ctx.io.run_for(10ms);
                if (stop!=Time::max()) for (auto& f:feeds) f->engine.tick(Clock::now());
                if (!next) std::this_thread::sleep_for(10ms);
            }
            auto used=cpu()-before;
            for (auto& f:feeds) f->sockets.stop();
            for (auto& f:feeds) if (f->sockets.failure) std::rethrow_exception(f->sockets.failure);
            if (!session.abort) {
                std::osyncstream out(std::cout);
                out<<"WORKER worker="<<lane<<" seconds="<<o.lanes.seconds<<" cpu_pct="<<100*used/o.lanes.seconds<<'\n';
                for (auto& f:feeds) {
                    auto& e=f->engine;
                    e.stopping=true;
                    e.tick(Clock::now());
                    for (auto& p:e.parents.all()) p.print(out,f->market.symbol);
                    if constexpr (!Port::shadow) {
                        for (unsigned i=0;i<e.serial;++i) {
                            auto id=f->port.key(i);
                            auto entry=f->port.find(id);
                            out<<"CHILD "<<f->market.symbol<<" id="<<id<<" parent="<<(entry ? entry->order.parent : 0)
                               <<" status="<<(entry ? name(entry->report.state) : "unknown")
                               <<" side="<<(entry && entry->order.side==Side::sell ? "sell":"buy")
                               <<" filled="<<format(entry ? entry->report.filled : 0)
                               <<" avg="<<format(entry ? entry->report.average : 0)
                               <<" fee="<<signed_format(entry ? entry->report.fee : 0)<<'\n';
                        }
                        out<<"POSITION "<<f->market.symbol<<" net="<<signed_format(e.d.position.net)
                           <<" avg="<<format(e.d.position.average)<<" realized="<<signed_format(e.d.position.realized)
                           <<" fees="<<signed_format(e.d.position.quote_fees)<<" active="<<e.d.active<<'\n';
                    }
                    e.metrics.print(out,f->market.symbol);
                    if (e.failed) throw ApiError("strategy failure");
                }
                if (recorder) out<<"RECORD worker="<<lane<<" dropped="<<recorder->finish()<<'\n';
            }
        } catch (...) {
            session.abort=true;
            for (auto& f:feeds) f->sockets.stop();
            throw;
        }
    });
    if (session.abort) throw ApiError("strategy feed interrupted");
    auto total=std::make_unique<Metrics>();
    for (auto& item:stats) total->merge(item);
    total->print(std::cout,"ALL");
}
}
void run(std::span<const Symbol> symbols,const Options& o,const Keys* keys) {
    if (keys || o.lanes.shadow==o.paper) throw ApiError("expected public port");
    if (!Registry::visit(o.strategy,[&]<class S>{
            if (o.paper) observe<S,PaperPort>(symbols,o);
            else observe<S,ShadowPort>(symbols,o);
        }))
        throw std::invalid_argument("unknown strategy");
}
} // namespace dt::strategy

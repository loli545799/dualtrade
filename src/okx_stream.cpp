#include "okx_group.hpp"
#include "warm_path.hpp"
#include "dualtrade/builtin.hpp"
#include "reconnect.hpp"
#include "watch_lane.hpp"
#include <iostream>
#include <syncstream>
#include <thread>

namespace dt::okstream {
std::string subscribe(const Market& m,std::string channel) {
    auto arg=R"({"op":"subscribe","args":[{"channel":")"+channel+R"(","instId":")"+m.symbol+'"';
    if (channel=="orders") arg+=m.traits().perpetual ? R"(,"instType":"SWAP")" : R"(,"instType":"SPOT")";
    return arg+"}]}";
}

Quotes::Quotes(Group& sockets,const Market& m,unsigned sources,unsigned retries,decltype(emit) handler,
               bool continuous):market(m),pair(sources),emit(std::move(handler)) {
    for (unsigned i=0;i<sources;++i) {
        auto& ch=sockets.add(m.ws_path(),m.subscription(),[this,i](auto message,auto t0){
            Quote quote;
            auto status=try_quote(market,message,quote);
            if (status==WireStatus::control) return Flow::more;
            if (status!=WireStatus::ok) return Flow::malformed;
            auto epochs=pair.epochs();
            // Only cache an accepted BBO, never a late duplicate. Copy the
            // frame after the live callback and before Beast reuses it.
            return flow(pair.accept(i,quote.sequence,{},false,t0,quote,[&](const Quote& q,auto t){
                if (pair.epochs()!=epochs)
                    std::osyncstream(std::cerr)<<market.symbol<<" BBO resync epoch="<<pair.epochs()<<'\n';
                auto more=emit(q,t);
                if (warmer) warmer->remember(message);
                return more;
            }));
        });
        if (sources==2 || continuous) {
            ch.retries=retries;
            ch.dropped=[this,i,continuous]{
                auto result=pair.drop(i,emit);
                if (continuous && result==Merge::gap) {
                    std::osyncstream(std::cerr)<<market.symbol<<" quote unavailable, awaiting new epoch\n";
                    pair.reset();
                    return Merge::more;
                }
                return result;
            };
        }
    }
}
void Quotes::print() const {
    if (pair.sources()==2) {
        std::osyncstream out(std::cout);
        pair.stats.print(out,market.symbol,"bbo-tbt");
    }
}
} // namespace dt::okstream

namespace dt {
using namespace okstream;
namespace {
void backoff(const Market& m,unsigned attempt,Clock::time_point until=Clock::time_point::max()) {
    std::osyncstream(std::cerr)<<m.traits().name<<" resubscribing, attempt "<<attempt+1<<'\n';
    std::this_thread::sleep_until(std::min(until,Clock::now()+retry_delay(attempt)));
}
}
void redundant_stream(const Market& m,const OnQuote& handler,unsigned retries) {
    for (unsigned attempt=0;;++attempt) {
        Context ctx;
        Group sockets(ctx,m);
        Quotes quotes(sockets,m,2,retries,[&](const Quote& q,auto){return handler(q);});
        try {sockets.run();}
        catch (const SequenceGap&) {
            quotes.print();
            if (attempt>=retries) throw;
            backoff(m,attempt);
            continue;
        }
        quotes.print();
        return;
    }
}

void WsOrders::run(Gateway& gateway,const WsHooks& hooks,std::chrono::seconds timeout) {
    const auto& market=gateway.api_.market;
    if (hooks.loop.busy_poll) profile::require_pinned();
    std::optional<QuoteWarmup> warmer;
    if (hooks.loop.warm_us) warmer.emplace(market,gateway.rules_);
    Context ctx;
    Group sockets(ctx,market);
    LatencyLog log;
    std::unique_ptr<WsOrders> router;
    auto last_send_limit=Clock::time_point::max();
    auto& orders=sockets.add("/ws/v5/private",subscribe(market,"orders"),{},&gateway.keys_);
    orders.offset_ms=gateway.offset_;
    orders.opened=[&]{
        router=std::make_unique<WsOrders>(gateway,orders.queue(),[&](bool idle){
            last_send_limit=Clock::now()+WsRequests::timeout;
            if (idle) sockets.write_next(orders);
        });
    };
    auto arm=[&]{
        auto due=router->next_deadline();
        if (hooks.waiting && hooks.waiting()) due=std::min(due,last_send_limit);
        if (sockets.watchdog.expiry()==due) return;
        sockets.watchdog.expires_at(due);
        if (due==Clock::time_point::max()) return;
        sockets.watchdog.async_wait([&sockets,due](auto ec){
            if (!ec && sockets.watchdog.expiry()==due)
                sockets.stop(std::make_exception_ptr(ApiError("WS response timeout")));
        });
    };
    orders.frame=[&](auto msg,auto){
        if (router->try_receive(msg,hooks)==WireStatus::malformed) return Flow::malformed;
        arm();
        return keep(!hooks.done());
    };
    Quotes quotes(sockets,market,hooks.sources,3,[&](const Quote& q,auto t0){
        if (router && router->ready()) {
            router->on_quote(hooks,q,t0,log);
            arm();
        }
        return !hooks.done();
    });
    quotes.warmer=warmer ? &*warmer : nullptr;
    auto print=[&]{
        quotes.print();
        std::osyncstream out(std::cout);
        log.print(out,market.symbol);
        if (warmer || hooks.loop.busy_poll)
            out<<"LOOP busy_poll="<<hooks.loop.busy_poll<<" warm_us="<<hooks.loop.warm_us
               <<" warm_runs="<<(warmer ? warmer->runs() : 0)
               <<" warm_skips="<<(warmer ? warmer->skipped() : 0)<<'\n';
    };
    try {
        sockets.start(Clock::now()+timeout);
        run_ws_loop(ctx.io,sockets.stopped,hooks.loop,quotes.warmer);
        if (sockets.failure) std::rethrow_exception(sockets.failure);
        if (!hooks.done()) throw ApiError("OKX WS session timed out");
        if (!router || router->outstanding()) throw ApiError("WS session ended with unresolved requests");
    } catch (...) {
        gateway.recovery_required_=true;
        print();
        throw;
    }
    print();
}

void okx_feed(const Market& m,const FeedHandler& handler,unsigned retries) {
    DepthBook book(m);
    std::int64_t last_trade{};
    run_feed(book,handler,retries,[&] {
        Context ctx;
        Group sockets(ctx,m);
        Twin<BookPacket,16> books(handler.sources);
        Twin<Trade> prints(handler.sources);
        BookPacket packet{};
        std::array<TradeTape,2> tape{TradeTape(m),TradeTape(m)};
        auto level=[&](const BookPacket& data,auto){
            auto event=book.try_levels(data.view(m));
            if (event==BookEvent::gap || event==BookEvent::malformed) {
                sockets.stop(std::make_exception_ptr(SequenceGap("invalid merged book")));
                return false;
            }
            return event==BookEvent::heartbeat || handler.book(book,event);
        };
        auto trade=[&](const Trade& t,auto){
            if (t.id>last_trade) {handler.trade(t);last_trade=t.id;}
            return true;
        };
        for (unsigned i=0;i<handler.sources;++i) {
            auto& depth=sockets.add(m.ws_path(),subscribe(m,"books"),[&,i](auto msg,auto t0){
                auto status=decode_book(m,msg,packet,t0);
                if (status==WireStatus::control) return Flow::more;
                if (status!=WireStatus::ok) return Flow::malformed;
                std::optional<std::uint64_t> prev;
                if (!packet.snapshot) prev=packet.prev;
                return flow(books.accept(i,packet.next,prev,packet.snapshot,t0,packet,level));
            });
            auto& trades=sockets.add("/ws/v5/business",subscribe(m,"trades-all"),[&,i](auto msg,auto t0){
                std::span<const Trade> rows;
                if (tape[i].try_apply(msg,rows)==WireStatus::malformed) return Flow::malformed;
                for (const auto& t:rows) {
                    auto result=prints.accept(i,t.id,{},false,t0,t,trade);
                    if (result!=Merge::more) return flow(result);
                }
                return Flow::more;
            });
            if (handler.sources==2) {
                depth.retries=trades.retries=retries;
                depth.dropped=[&,i]{return books.drop(i,level);};
                trades.dropped=[&,i]{return prints.drop(i,trade);};
            }
        }
        sockets.run();
        if (handler.sources==2) {
            std::osyncstream out(std::cout);
            books.stats.print(out,m.symbol,"books");
            prints.stats.print(out,m.symbol,"trades-all");
        }
    },[&](unsigned attempt){backoff(m,attempt);});
}

void watch_orders(const Market& m, const Keys& keys, OrderManager& orders, std::chrono::seconds duration,
                  const std::function<void()>& synchronize, const OnOrder& on_order, unsigned retries) {
    if (m.live_data()) throw std::invalid_argument("live data cannot watch private orders");
    auto until = Clock::now() + duration;
    for (unsigned attempt = 0;; ++attempt) {
        try {
            Context ctx;
            Group sockets(ctx,m);
            bool ready = false;
            // Transfer OMS ownership to one worker for the entire connection.
            // REST synchronization may block, but reads and heartbeats continue.
            WatchLane lane([&](std::string_view msg) {
                if (apply_order_frame(m, orders, msg, on_order) == OrderEvent::subscribe) {
                    if (ready) throw ApiError("duplicate order subscription");
                    synchronize();
                    ready = true;
                }
            },[&sockets](std::exception_ptr error) {
                asio::post(sockets.ctx.io,[&sockets,error]{sockets.stop(error);});
            });
            sockets.add("/ws/v5/private", subscribe(m, "orders"), [&](std::string_view msg,auto) {
                lane.push(msg);
                return Flow::more;
            }, &keys);
            try { sockets.run(until); }
            catch (...) {
                lane.finish();
                throw;
            }
            lane.finish();
            if (!ready) throw ApiError("OKX order subscription timed out");
            return;
        } catch (const boost::system::system_error&) {
            if (attempt >= retries || Clock::now() >= until) throw;
        }
        backoff(m, attempt, until);
        if (Clock::now()>=until) throw ApiError("order watch expired during reconnect");
    }
}
} // namespace dt

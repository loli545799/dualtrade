#include "adapters/okx/okx_group.hpp"
#include <iostream>

using namespace dt;
using namespace dt::okstream;

int main(int argc,char** argv) try {
    if (argc!=2 || std::string_view(argv[1])!="--live-data") {
        std::cerr<<"expected public_ping --live-data\n";
        return 2;
    }
    constexpr unsigned count=120;
    const auto market=Market(Venue::okx_swap).public_feed();
    Context ctx;
    Group group(ctx,market);
    LatencyLog writes(count);
    Clock::time_point last_quote{};
    auto& ch=group.add(market.ws_path(),market.subscription(),[&](auto frame,auto t){
        Quote q;
        auto status=try_quote(market,frame,q);
        if (status==WireStatus::malformed) return Flow::malformed;
        if (status==WireStatus::ok) last_quote=t;
        return Flow::more;
    });
    unsigned sent=0;
    // Use one public channel and time only the application heartbeat.
    // Abort on stale input well before the regular idle heartbeat is due.
    std::function<void(beast::error_code)> send;
    send=[&](auto ec){
        if (ec || group.stopped) return;
        if (writes.count()==count) return group.stop();
        auto now=Clock::now();
        if (last_quote==Clock::time_point{} || now-last_quote>3s)
            throw ApiError("public ping requires an active BBO stream");
        if (sent!=writes.count() || !ch.queue().empty())
            throw ApiError("public ping write stalled");
        WriteStamp stamp{&writes,{}};
        stamp.tick.decision=Clock::now();
        ch.queue().push([](WsFrame& frame){frame="ping";});
        ch.queue().tag_last(stamp);
        group.write_next(ch);
        ++sent;
        group.watchdog.expires_after(1050ms);
        group.watchdog.async_wait(send);
    };
    ch.opened=[&]{
        group.watchdog.expires_after(2s);
        group.watchdog.async_wait(send);
    };
    group.run(Clock::now()+150s);
    if (sent!=count || writes.count()!=count) throw ApiError("incomplete public ping sample");
    std::cout<<"PUBLIC_PING "<<market.symbol<<" interval_ms=1050 n="<<sent<<'\n';
    writes.print(std::cout,market.symbol);
} catch (const std::exception& e) {
    std::cerr<<"public ping stopped: "<<e.what()<<'\n';
    return 1;
}

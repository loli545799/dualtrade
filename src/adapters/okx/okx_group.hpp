#pragma once
#include "dualtrade/ws_orders.hpp"
#include <dualtrade/connection_context.hpp>
#include "market/twin.hpp"

namespace dt::okstream {
using namespace net;
enum class Flow { more, stop, malformed, gap };
inline Flow flow(Merge result) {
    return result==Merge::more ? Flow::more : result==Merge::stop ? Flow::stop : Flow::gap;
}
inline Flow keep(bool more) {return more ? Flow::more : Flow::stop;}
using Frame=std::function<Flow(std::string_view,Clock::time_point)>;
struct Connection;
class QuoteWarmup;
struct Channel {
    std::string route,subscription;
    Frame frame;
    WsOrders* scheduled{}; // only while the private generation is active
    const Keys* login{};
    std::int64_t offset_ms{};
    std::function<void()> opened;
    std::function<Merge()> dropped;
    unsigned attempts{},retries{};
    std::shared_ptr<Connection> active;
    asio::steady_timer retry;
    explicit Channel(Context& ctx):retry(ctx.io){}
    WsWriteQueue& queue();
};
struct Group {
    Context& ctx;
    const std::string host,port,authority;
    const bool public_only;
    std::vector<std::unique_ptr<Channel>> channels;
    asio::steady_timer deadline{ctx.io},watchdog{ctx.io};
    std::exception_ptr failure;
    std::function<void(std::exception_ptr)> after_stop;
    bool stopped{};

    Group(Context&,const Market&);
    Channel& add(std::string path,std::string sub,Frame on_frame,const Keys* login=nullptr);
    void stop(std::exception_ptr reason={});
    void fail(Channel&,std::exception_ptr);
    void write_next(Channel&);
    asio::awaitable<void> keep_alive(Channel&,std::shared_ptr<Connection>);
    asio::awaitable<void> read(Channel&,std::shared_ptr<Connection>);
    void launch(Channel&);
    void start(Clock::time_point);
    void run(Clock::time_point until=Clock::time_point::max());
};
std::string subscribe(const Market&,std::string channel);
struct Quotes {
    const Market& market;
    Twin<Quote> pair;
    std::function<bool(const Quote&,Clock::time_point)> emit;
    QuoteWarmup* warmer{};
    Quotes(Group&,const Market&,unsigned sources,unsigned retries,decltype(emit),bool continuous=false);
    void print() const;
};
} // namespace dt::okstream

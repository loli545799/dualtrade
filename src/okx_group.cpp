#include "okx_group.hpp"
#include "dualtrade/builtin.hpp"
#include "reconnect.hpp"
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <iostream>
#include <syncstream>

namespace dt::okstream {
namespace ws=beast::websocket;
std::string subscribe(const Market& m,std::string channel) {
    auto arg=R"({"op":"subscribe","args":[{"channel":")"+channel+R"(","instId":")"+m.symbol+'"';
    if (channel=="orders") arg+=m.traits().perpetual ? R"(,"instType":"SWAP")" : R"(,"instType":"SPOT")";
    return arg+"}]}";
}
// Outstanding Beast operations own the retired connection, including its
// write buffers. No operation can advance a replacement connection.
// Beast ssl_stream grows a dynamic buffer for scatter writes. Pass one
// contiguous prefix instead. Only one write may be in flight per stream.
struct FrameTls : Tls {
    using Tls::Tls;
    std::array<char,16384> scratch;
    template<class Buffers,class Handler>
    auto async_write_some(const Buffers& data,Handler&& handler) {
        auto n=asio::buffer_copy(asio::buffer(scratch),data);
        return Tls::async_write_some(asio::const_buffer(scratch.data(),n),std::forward<Handler>(handler));
    }
};
template<class Handler>
void async_teardown(beast::role_type role,FrameTls& tls,Handler&& handler) {
    using ws::async_teardown;
    async_teardown(role,static_cast<Tls&>(tls),std::forward<Handler>(handler));
}
struct Connection {
    ws::stream<FrameTls> wire;
    asio::steady_timer heartbeat;
    WsWriteQueue writes;
    Clock::time_point last_rx{};
    Connection(Context& ctx,bool login):wire(ctx.io,ctx.tls),heartbeat(ctx.io),writes(login?33:1){}
    void close() {
        heartbeat.cancel();
        wire.set_option(ws::stream_base::timeout{ws::stream_base::none(),ws::stream_base::none(),false});
        beast::error_code ignored;
        beast::get_lowest_layer(wire).socket().close(ignored);
    }
};
WsWriteQueue& Channel::queue() {
    if (!active) throw ApiError("inactive WS generation");
    return active->writes;
}
Group::Group(Context& c,const Market& m):ctx(c),host(m.ws_host()),port(m.ws_port()),
    authority(port=="443"?host:host+":"+port),public_only(m.live_data()) {
    if (!okx(m)) throw std::invalid_argument("OKX market required");
}
Channel& Group::add(std::string path,std::string sub,Frame handler,const Keys* login) {
    if (public_only && (login || (path!="/ws/v5/public" && path!="/ws/v5/business")))
        throw ApiError("live data only permits public subscriptions");
    auto& ch=*channels.emplace_back(std::make_unique<Channel>(ctx));
    ch.route=std::move(path);
    ch.subscription=std::move(sub);
    ch.frame=std::move(handler);
    ch.login=login;
    return ch;
}
void Group::stop(std::exception_ptr reason) {
    if (stopped) return;
    stopped=true;
    failure=reason;
    deadline.cancel();
    watchdog.cancel();
    for (auto& c:channels) {
        c->retry.cancel();
        if (auto old=std::exchange(c->active,{})) old->close();
    }
    if (after_stop) {
        try {after_stop(failure);} catch (...) {if (!failure) failure=std::current_exception();}
    }
}
void Group::fail(Channel& ch,std::exception_ptr reason) try {
    if (stopped || !ch.active) return;
    auto old=std::exchange(ch.active,{});
    old->close();
    if (!ch.dropped) return stop(reason);
    auto result=ch.dropped();
    if (result==Merge::stop) return stop();
    if (result==Merge::gap) return stop(std::make_exception_ptr(SequenceGap("feed unavailable")));
    if (ch.attempts>=ch.retries) {
        if (ch.login) return stop(reason);
        std::osyncstream(std::cerr)<<"public WS retry limit reached, continuing on surviving source\n";
        return;
    }
    auto delay=retry_delay(ch.attempts++);
    ch.retry.expires_after(delay);
    ch.retry.async_wait([this,&ch](auto ec){if (!ec && !stopped) launch(ch);});
} catch (...) {stop(std::current_exception());}

void Group::write_next(Channel& ch) {
    auto conn=ch.active;
    if (stopped || !conn) throw ApiError("WS session stopped");
    conn->wire.async_write(asio::buffer(conn->writes.front()),
        [this,&ch,conn](beast::error_code ec,std::size_t) {
            auto t3=Clock::now();
            if (ch.active!=conn) return;
            if (ec) return fail(ch,std::make_exception_ptr(boost::system::system_error(ec)));
            if (ch.scheduled) ch.scheduled->completed(t3);
            conn->writes.complete(t3);
            if (!conn->writes.empty()) write_next(ch);
            else if (ch.scheduled) {
                try {ch.scheduled->pump();} catch (...) {fail(ch,std::current_exception());}
            }
        });
    // This executor is single-threaded. The completion handler cannot
    // consume the front slot until we give control back to Asio.
    if (ch.scheduled) ch.scheduled->initiated();
    conn->writes.initiated();
}
asio::awaitable<void> Group::keep_alive(Channel& ch,std::shared_ptr<Connection> conn) {
    while (ch.active==conn) {
        conn->heartbeat.expires_after(5s);
        co_await conn->heartbeat.async_wait(use_awaitable);
        if (ch.active!=conn || Clock::now()-conn->last_rx<15s) continue;
        if (conn->writes.empty()) {
            conn->writes.push([](WsFrame& frame){frame="ping";});
            write_next(ch);
        }
    }
}
asio::awaitable<void> Group::read(Channel& ch,std::shared_ptr<Connection> conn) {
    auto& wire=conn->wire;
    co_await ctx.connect(wire.next_layer(),host,port);
    if (ch.active!=conn) {conn->close();co_return;}
    wire.set_option(ws::stream_base::timeout{6s,30s,false});
    wire.read_message_max(256*1024);
    co_await wire.async_handshake(authority,ch.route,use_awaitable);
    if (ch.active!=conn) co_return;
    wire.text(true);
    beast::flat_static_buffer<256*1024> buf;
    if (ch.login) {
        auto login=okx_ws_login(*ch.login,now_ms()+ch.offset_ms);
        co_await wire.async_write(asio::buffer(login),use_awaitable);
        co_await wire.async_read(buf,use_awaitable);
        auto raw=buf.data();
        if (!login_ok({static_cast<const char*>(raw.data()),raw.size()}))
            throw ApiError("OKX private WebSocket login failed");
        buf.consume(buf.size());
    }
    co_await wire.async_write(asio::buffer(ch.subscription),use_awaitable);
    if (ch.active!=conn) co_return;
    conn->last_rx=Clock::now();
    if (ch.opened) ch.opened();
    asio::co_spawn(ctx.io,keep_alive(ch,conn),[this,&ch,conn](std::exception_ptr e){
        if (e && ch.active==conn) fail(ch,e);
    });
    while (ch.active==conn) {
        co_await wire.async_read(buf,use_awaitable);
        const auto t0=Clock::now();
        if (ch.active!=conn) co_return;
        conn->last_rx=t0;
        const auto raw=buf.data();
        std::string_view msg(static_cast<const char*>(raw.data()),raw.size());
        if (msg!="pong") {
            auto result=ch.frame(msg,t0);
            if (result==Flow::stop) {stop();co_return;}
            if (result==Flow::gap) {stop(std::make_exception_ptr(SequenceGap("merged sequence gap")));co_return;}
            if (result==Flow::malformed) {
                fail(ch,std::make_exception_ptr(SequenceGap("invalid WS frame")));
                co_return;
            }
        }
        buf.consume(raw.size());
    }
}
void Group::launch(Channel& ch) try {
    auto conn=ch.active=std::make_shared<Connection>(ctx,ch.login!=nullptr);
    asio::co_spawn(ctx.io,read(ch,conn),[this,&ch,conn](std::exception_ptr error){
        if (ch.active!=conn) return;
        if (!error) return stop();
        try {std::rethrow_exception(error);}
        catch (const boost::system::system_error&) {fail(ch,error);}
        catch (...) {stop(error);} // Never replay user callbacks or rejected operations.
    });
} catch (...) {stop(std::current_exception());}
void Group::start(Clock::time_point until) {
    if (until!=Clock::time_point::max()) {
        deadline.expires_at(until);
        deadline.async_wait([this](auto ec){if (!ec) stop();});
    }
    for (auto& c:channels) if (!stopped) launch(*c);
}
void Group::run(Clock::time_point until) {
    start(until);
    ctx.io.run();
    if (failure) std::rethrow_exception(failure);
}
} // namespace dt::okstream

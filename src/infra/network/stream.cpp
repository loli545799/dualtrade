#include <dualtrade/network/tls.hpp>
#include "dualtrade/builtin.hpp"
#include "reconnect.hpp"
#include <boost/asio/redirect_error.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <iostream>
#include <syncstream>
#include <thread>

namespace dt {
using namespace net;
namespace ws = beast::websocket;

static asio::awaitable<void> listen(Context& ctx, const Market& market, const OnQuote& callback) {
    ws::stream<Tls> wire(ctx.io, ctx.tls);
    const auto host = market.ws_host();
    const auto port=market.ws_port();
    co_await ctx.connect(wire.next_layer(), host,port);
    wire.set_option(ws::stream_base::timeout{6s, 12s, false});
    wire.read_message_max(65536);
    auto path = market.ws_path();
    const auto authority=port=="443" ? host : host+":"+port;
    co_await wire.async_handshake(authority, path, use_awaitable);
    auto sub = market.subscription();
    if (!sub.empty()) {
        wire.text(true);
        co_await wire.async_write(asio::buffer(sub), use_awaitable);
    }

    beast::flat_static_buffer<65536> buf;
    std::uint64_t sequence = 0;
    for (;;) {
        co_await wire.async_read(buf, use_awaitable);
        auto bytes = buf.data();
        std::string_view frame(static_cast<const char*>(bytes.data()), bytes.size());
        std::optional<Quote> quote;
        if (okx(market) || &market.adapter()==&exchange_ops<BinanceSpot> ||
            &market.adapter()==&exchange_ops<BinanceUm>) {
            Quote q;
            auto status=try_quote(market,frame,q);
            if (status==WireStatus::malformed) throw SequenceGap("malformed quote");
            if (status==WireStatus::ok) quote=q;
        } else quote=parse_frame(market,frame);
        buf.consume(bytes.size());
        if (!quote || (sequence && quote->sequence <= sequence)) continue;
        sequence = quote->sequence;
        if (!callback(*quote)) break;
    }
    beast::error_code ignored;
    co_await wire.async_close(ws::close_code::normal, asio::redirect_error(use_awaitable, ignored));
}

void redundant_stream(const Market&,const OnQuote&,unsigned);
void stream(const Market& market, const OnQuote& callback, unsigned retries,unsigned sources) {
    if (sources==2 && okx(market)) return redundant_stream(market,callback,retries);
    if (sources!=1) throw std::invalid_argument("dual feed requires OKX");
    Context ctx;
    for (unsigned attempt = 0;; ++attempt) {
        try {
            ctx.run(listen(ctx, market, callback));
            return;
        } catch (const boost::system::system_error& e) {
            if (attempt >= retries) throw;
            std::osyncstream(std::cerr) << market.traits().name << " reconnect " << e.what() << '\n';
            std::this_thread::sleep_for(retry_delay(attempt));
        }
    }
}
} // namespace dt

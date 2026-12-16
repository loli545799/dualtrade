#include "dualtrade/depth.hpp"
#include "dualtrade/builtin.hpp"
#include "reconnect.hpp"
#include "dualtrade/manager.hpp"
#include "dualtrade/ws_orders.hpp"
#include "tls.hpp"
#include "watch_lane.hpp"

#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <iostream>
#include <syncstream>
#include <thread>

namespace dt {
namespace {
using namespace net;
namespace ws = beast::websocket;
using Frame = std::function<bool(std::string_view)>;

struct Channel {
    ws::stream<Tls> wire;
    asio::steady_timer heartbeat;
    std::string route, subscription;
    Frame frame;
    const Keys* login;
    Clock::time_point last_rx{};
    WsWriteQueue writes;
    std::int64_t offset_ms{};

    Channel(Context& c, std::string path, std::string sub, Frame handler, const Keys* keys)
        : wire(c.io, c.tls), heartbeat(c.io), route(std::move(path)), subscription(std::move(sub)),
          frame(std::move(handler)), login(keys), writes(keys ? 33 : 1) {}
};

// All channels for one instrument share the same executor. If either drops,
// stop the pair so the consumer cannot trade on a stale or partial book.
struct Group {
    Context ctx;
    std::string host;
    std::vector<std::unique_ptr<Channel>> channels;
    asio::steady_timer deadline{ctx.io};
    asio::steady_timer watchdog{ctx.io};
    std::exception_ptr failure;
    bool stopped{};

    explicit Group(const Market& m) : host(m.ws_host()) {
        if (!okx(m)) throw std::invalid_argument("OKX market required");
    }

    void add(std::string path, std::string sub, Frame on_frame, const Keys* login = nullptr) {
        channels.emplace_back(std::make_unique<Channel>(ctx, std::move(path), std::move(sub),
                                                       std::move(on_frame), login));
    }

    void stop(std::exception_ptr reason = {}) {
        if (stopped) return;
        stopped = true;
        failure = reason;
        deadline.cancel();
        watchdog.cancel();
        for (auto& channel : channels) {
            channel->heartbeat.cancel();
            // A closed TCP socket does not disarm Beast's idle timer. Leaving
            // it outstanding delays io_context::run() by up to 30 seconds.
            channel->wire.set_option(ws::stream_base::timeout{ws::stream_base::none(),
                                                              ws::stream_base::none(), false});
            beast::error_code ignored;
            beast::get_lowest_layer(channel->wire).socket().close(ignored);
        }
    }

    // A Beast stream permits one write at a time. All producers, including
    // the heartbeat, run on the same executor and share this bounded queue.
    void write_next(Channel& ch) {
        ch.wire.async_write(asio::buffer(ch.writes.front()),
            [this, &ch](beast::error_code ec, std::size_t) {
                if (stopped) return;
                if (ec) {
                    stop(std::make_exception_ptr(boost::system::system_error(ec)));
                    return;
                }
                ch.writes.pop();
                if (!ch.writes.empty()) write_next(ch);
            });
    }

    asio::awaitable<void> keep_alive(Channel& ch) {
        while (!stopped) {
            ch.heartbeat.expires_after(5s);
            co_await ch.heartbeat.async_wait(use_awaitable);
            if (stopped || Clock::now() - ch.last_rx < 15s) continue;
            if (ch.writes.empty()) {
                ch.writes.push([](WsFrame& frame) { frame = "ping"; });
                write_next(ch);
            }
        }
    }

    asio::awaitable<void> read(Channel& ch) {
        auto& wire = ch.wire;
        co_await ctx.connect(wire.next_layer(), host);
        if (stopped) co_return;
        wire.set_option(ws::stream_base::timeout{6s, 30s, false});
        wire.read_message_max(256 * 1024);
        co_await wire.async_handshake(host, ch.route, use_awaitable);
        wire.text(true);
        beast::flat_static_buffer<256 * 1024> buf;
        if (ch.login) {
            auto login = okx_ws_login(*ch.login, now_ms() + ch.offset_ms);
            co_await wire.async_write(asio::buffer(login), use_awaitable);
            co_await wire.async_read(buf, use_awaitable);
            auto raw = buf.data();
            if (!login_ok({static_cast<const char*>(raw.data()), raw.size()}))
                throw ApiError("OKX private WebSocket login failed");
            buf.consume(buf.size());
        }
        co_await wire.async_write(asio::buffer(ch.subscription), use_awaitable);
        ch.last_rx = Clock::now();
        asio::co_spawn(ctx.io, keep_alive(ch), [this](std::exception_ptr e) { if (e) stop(e); });
        while (!stopped) {
            co_await wire.async_read(buf, use_awaitable);
            if (stopped) co_return;
            ch.last_rx = Clock::now();
            const auto raw = buf.data();
            const std::string_view msg(static_cast<const char*>(raw.data()), raw.size());
            if (msg != "pong" && !ch.frame(msg)) co_return;
            buf.consume(raw.size());
        }
    }

    void run(Clock::time_point until = Clock::time_point::max()) {
        if (until != Clock::time_point::max()) {
            deadline.expires_at(until);
            deadline.async_wait([this](auto ec) { if (!ec) stop(); });
        }
        for (auto& c : channels)
            asio::co_spawn(ctx.io, read(*c), [this](std::exception_ptr e) { stop(e); });
        ctx.io.run();
        if (failure) std::rethrow_exception(failure);
    }
};

std::string subscribe(const Market& m, std::string channel) {
    auto arg = R"({"op":"subscribe","args":[{"channel":")" + channel + R"(","instId":")" + m.symbol + '"';
    if (channel == "orders") arg += m.traits().perpetual ? R"(,"instType":"SWAP")" : R"(,"instType":"SPOT")";
    return arg + "}]}";
}

void backoff(const Market& m, unsigned attempt, Clock::time_point until=Clock::time_point::max()) {
    std::osyncstream(std::cerr) << m.traits().name << " resubscribing, attempt " << attempt + 1 << '\n';
    std::this_thread::sleep_until(std::min(until,Clock::now()+retry_delay(attempt)));
}
} // namespace

void WsOrders::run(Gateway& gateway, const WsHooks& hooks, std::chrono::seconds timeout) {
    const auto& market = gateway.api_.market;
    Group sockets(market);
    auto last_send_limit = Clock::time_point::max();
    sockets.add("/ws/v5/private", subscribe(market, "orders"), {}, &gateway.keys_);
    auto& orders = *sockets.channels.front();
    orders.offset_ms = gateway.offset_;
    WsOrders router(gateway, orders.writes, [&](bool idle) {
        if (sockets.stopped) throw ApiError("WS session stopped");
        last_send_limit = Clock::now() + WsRequests::timeout;
        if (idle) sockets.write_next(orders);
    });
    // A later request cannot extend the deadline of an earlier one. The demo
    // also waits for an order push after an ACK has left the request table.
    auto arm = [&] {
        auto due = router.next_deadline();
        if (hooks.waiting && hooks.waiting()) due = std::min(due, last_send_limit);
        if (sockets.watchdog.expiry() == due) return;
        sockets.watchdog.expires_at(due);
        if (due == Clock::time_point::max()) return;
        sockets.watchdog.async_wait([&sockets, due](auto ec) {
            if (!ec && sockets.watchdog.expiry() == due)
                sockets.stop(std::make_exception_ptr(ApiError("WS response timeout")));
        });
    };
    // A failed trading socket is not automatically reconnected. The owner
    // must reconcile any outstanding client IDs before starting a new session.
    orders.frame = [&](std::string_view message) {
        router.receive(message, hooks);
        arm();
        return !hooks.done();
    };
    std::uint64_t last = 0;
    Exchanges::visit(market,[&]<class A> {
        if constexpr (std::derived_from<A,OkxProtocol>) {
            sockets.add(market.ws_path(), market.subscription(), [&](std::string_view message) {
                auto quote = decode_frame<A>(market, message);
                if (router.ready() && quote && (!last || quote->sequence > last)) {
                    last = quote->sequence;
                    hooks.quote(router, *quote);
                    arm();
                }
                return !hooks.done();
            });
        }
    });
    try {
        sockets.run(Clock::now() + timeout);
        if (!hooks.done()) throw ApiError("OKX WS session timed out");
        if (router.outstanding()) throw ApiError("WS session ended with unresolved requests");
    } catch (...) {
        gateway.recovery_required_=true;
        throw;
    }
}

void okx_feed(const Market& m, const FeedHandler& handler, unsigned retries) {
    DepthBook book(m);
    TradeTape tape(m);
    run_feed(book,handler,retries,[&] {
        Group sockets(m);
        sockets.add(m.ws_path(), subscribe(m, "books"), [&](std::string_view msg) {
            auto event = book.apply(msg);
            if (event == BookEvent::control || event == BookEvent::heartbeat) return true;
            return handler.book(book, event);
        });
        sockets.add("/ws/v5/business", subscribe(m, "trades-all"), [&](std::string_view msg) {
            for (const auto& t : tape.apply(msg)) handler.trade(t);
            return true;
        });
        sockets.run();
    },[&](unsigned attempt){ backoff(m,attempt); });
}

void watch_orders(const Market& m, const Keys& keys, OrderManager& orders, std::chrono::seconds duration,
                  const std::function<void()>& synchronize, const OnOrder& on_order, unsigned retries) {
    auto until = Clock::now() + duration;
    for (unsigned attempt = 0;; ++attempt) {
        try {
            Group sockets(m);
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
            sockets.add("/ws/v5/private", subscribe(m, "orders"), [&](std::string_view msg) {
                lane.push(msg);
                return true;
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

#include <dualtrade/connection_context.hpp>
#include <algorithm>
#include <boost/beast/http.hpp>

namespace dt {
using namespace net;
namespace http = beast::http;

struct Https::Session : Context {
    const ExchangeOps* const exchange_ops;
    const std::string host;
    const ExchangeTraits& traits;
    std::optional<std::array<std::string,3>> public_paths;
    std::unique_ptr<Tls> socket;
    beast::flat_buffer buffer;

    explicit Session(const Market& market)
        : exchange_ops(&market.adapter()), host(market.host()), traits(market.traits()) {
        if (market.live_data())
            public_paths=std::array{market.time_path(),market.rules_path(),market.quote_path()};
    }

    void disconnect() {
        socket.reset();
        buffer.consume(buffer.size());
    }

    asio::awaitable<Reply> exchange(const Request& r) {
        if (!socket) {
            socket = std::make_unique<Tls>(io, tls);
            co_await connect(*socket, host);
        }
        http::request<http::string_body> req(http::string_to_verb(r.method), r.path, 11);
        req.set(http::field::host, host);
        req.set(http::field::user_agent, "dualtrade/0.1");
        for (const auto& [key, value] : r.headers) req.set(key, value);
        if (!public_paths && !traits.demo_header.empty()) req.set(traits.demo_header,traits.demo_value);
        if (!r.body.empty() || r.method == "POST") {
            req.body() = r.body;
            req.set(http::field::content_type,traits.content_type);
            req.prepare_payload();
        }

        auto& tcp_stream = beast::get_lowest_layer(*socket);
        tcp_stream.expires_after(6s);
        co_await http::async_write(*socket, req, use_awaitable);
        http::response_parser<http::string_body> parser;
        parser.body_limit(8 * 1024 * 1024);
        co_await http::async_read(*socket, buffer, parser, use_awaitable);
        tcp_stream.expires_never();
        auto response = parser.release();
        if (!response.keep_alive()) disconnect();
        co_return Reply{response.result_int(), std::move(response.body())};
    }
};

Https::Https(const Market& market) : session_(std::make_unique<Session>(market)) {}
Https::~Https() = default;
const ExchangeOps* Https::bound_exchange() const noexcept { return session_->exchange_ops; }
Reply Https::send(const Request& req) {
    if (const auto& paths=session_->public_paths; paths &&
        (req.method!="GET" || !req.body.empty() || !req.headers.empty() ||
         std::find(paths->begin(),paths->end(),req.path)==paths->end()))
        throw std::invalid_argument("live data requires an unsigned public GET");
    try {
        return session_->run(session_->exchange(req));
    } catch (...) {
        // A write may have reached the exchange. Never replay at transport level.
        session_->disconnect();
        throw;
    }
}
} // namespace dt

#pragma once

#include "dualtrade/network.hpp"

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <openssl/ssl.h>

namespace dt::net {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace ssl = asio::ssl;
using tcp = asio::ip::tcp;
using Tls = beast::ssl_stream<beast::tcp_stream>;
using asio::use_awaitable;
using namespace std::chrono_literals;

struct Context {
    asio::io_context io{1};
    ssl::context tls{ssl::context::tls_client};

    Context() {
        tls.set_default_verify_paths();
        tls.set_verify_mode(ssl::verify_peer);
        if (!SSL_CTX_set_min_proto_version(tls.native_handle(), TLS1_2_VERSION))
            throw std::runtime_error("TLS configuration failed");
    }

    template<typename T> T run(asio::awaitable<T> op) {
        io.restart();
        auto result = asio::co_spawn(io, std::move(op), asio::use_future);
        io.run();
        return result.get();
    }

    asio::awaitable<void> connect(Tls& socket, const std::string& host, std::string port="443") {
        if (!SSL_set_tlsext_host_name(socket.native_handle(), host.c_str()))
            throw std::runtime_error("TLS SNI failed");
        socket.set_verify_callback(ssl::host_name_verification(host));
        auto dns = std::make_shared<tcp::resolver>(io);
        asio::steady_timer timer(io, 5s);
        timer.async_wait([dns](beast::error_code ec) { if (!ec) dns->cancel(); });
        auto addresses = co_await dns->async_resolve(host, port, use_awaitable);
        timer.cancel();
        auto& tcp_stream = beast::get_lowest_layer(socket);
        tcp_stream.expires_after(6s);
        co_await tcp_stream.async_connect(addresses, use_awaitable);
        tcp_stream.socket().set_option(tcp::no_delay(true));
        co_await socket.async_handshake(ssl::stream_base::client, use_awaitable);
        tcp_stream.expires_never();
    }
};
} // namespace dt::net

#pragma once
#if !defined(DT_BUILD_LOOPBACK) || defined(DT_LIMITS_PRODUCTION) || defined(DT_CONTEXT_PRODUCTION)
#error "Incompatible loopback connection_context policy"
#endif
#define DT_CONTEXT_LOOPBACK 1
#include <dualtrade/network.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <openssl/x509v3.h>

namespace dt::net {
namespace asio=boost::asio;
namespace beast=boost::beast;
namespace ssl=asio::ssl;
using tcp=asio::ip::tcp;
using Tls=beast::ssl_stream<beast::tcp_stream>;
using asio::use_awaitable;
using namespace std::chrono_literals;

inline unsigned short listen_port;
inline std::unique_ptr<X509,decltype(&X509_free)> leaf{nullptr,X509_free};
inline void configure(std::string_view host,unsigned port,const char* path) {
    if (host!="127.0.0.1") throw std::invalid_argument("literal 127.0.0.1 required");
    if (!port || port>65535) throw std::invalid_argument("invalid port");
    std::unique_ptr<BIO,decltype(&BIO_free)> input(BIO_new_file(path,"r"),BIO_free);
    leaf.reset(input ? PEM_read_bio_X509(input.get(),nullptr,nullptr,nullptr) : nullptr);
    if (!leaf || X509_self_signed(leaf.get(),1)!=1 ||
        X509_check_ip_asc(leaf.get(),"127.0.0.1",0)!=1)
        throw std::invalid_argument("expected self-signed loopback certificate");
    listen_port=port;
}
struct Context {
    asio::io_context io{1};
    ssl::context tls{ssl::context::tls_client};
    Context() {
        auto ctx=tls.native_handle();
        if (!leaf || !SSL_CTX_set_min_proto_version(ctx,TLS1_2_VERSION) ||
            !X509_STORE_add_cert(SSL_CTX_get_cert_store(ctx),leaf.get()))
            throw std::runtime_error("certificate setup failed");
        tls.set_verify_mode(ssl::verify_peer);
        tls.set_verify_callback([](bool ok,ssl::verify_context& cert) {
            auto store=cert.native_handle();
            return ok && X509_STORE_CTX_get_error_depth(store)==0 &&
                X509_cmp(leaf.get(),X509_STORE_CTX_get_current_cert(store))==0;
        });
    }
    template<class T> T run(asio::awaitable<T> op) {
        io.restart();
        auto result=asio::co_spawn(io,std::move(op),asio::use_future);
        io.run();
        return result.get();
    }
    asio::awaitable<void> connect(Tls& socket,const std::string&,std::string={}) {
        auto& wire=beast::get_lowest_layer(socket);
        wire.expires_after(6s);
        co_await wire.async_connect(tcp::endpoint(asio::ip::address_v4::loopback(),listen_port),use_awaitable);
        wire.socket().set_option(tcp::no_delay(true));
        co_await socket.async_handshake(ssl::stream_base::client,use_awaitable);
        wire.expires_never();
    }
};
} // namespace dt::net

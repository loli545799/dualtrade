// Optional loopback probe. No exchange, credentials or order transport.
#include <dualtrade/network/tls.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <iostream>

int main(int argc,char** argv) {
    using namespace dt::net;
    using Stream=beast::websocket::stream<Tls>;
    if (argc!=3) return 2; // ephemeral loopback certificate and its key
    asio::io_context server_io;
    ssl::context server_tls(ssl::context::tls_server);
    server_tls.use_certificate_chain_file(argv[1]);
    server_tls.use_private_key_file(argv[2],ssl::context::pem);
    tcp::acceptor listener(server_io,{asio::ip::address_v4::loopback(),0});
    const auto endpoint=listener.local_endpoint();
    std::string payload(220,'x');
    auto peer=std::async(std::launch::async,[&]{
        Stream server(server_io,server_tls);
        listener.accept(beast::get_lowest_layer(server).socket());
        server.next_layer().handshake(ssl::stream_base::server);
        server.accept();
        beast::flat_buffer frame;
        server.read(frame);
        return beast::buffers_to_string(frame.data())==payload;
    });

    Context client;
    client.tls.load_verify_file(argv[1]);
    Stream wire(client.io,client.tls);
    wire.next_layer().set_verify_callback(ssl::host_name_verification("127.0.0.1"));
    beast::get_lowest_layer(wire).socket().connect(endpoint);
    wire.next_layer().handshake(ssl::stream_base::client);
    wire.handshake("127.0.0.1","/");
    wire.text(true);
    beast::flat_buffer inbox;
    wire.async_read(inbox,[](auto,auto){}); // pending read as on the private channel
    bool complete=false;
    wire.async_write(asio::buffer(payload),[&](auto ec,auto n){complete=!ec && n==payload.size();});
    // The client has one thread. No handler can run until the run() below.
    auto early=peer.wait_for(1s)==std::future_status::ready;
    auto inline_completion=complete;
    client.io.run();
    bool received=peer.get();
    std::cout<<"LOOPBACK bytes="<<payload.size()<<" received_before_run="<<(early && received)
             <<" completed_inline="<<inline_completion<<" completed_after_run="<<complete<<'\n';
    return received && complete && !inline_completion ? 0 : 1;
}

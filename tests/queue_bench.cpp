#include "tls.hpp"
#include "dualtrade/ws_orders.hpp"
#include "histogram.hpp"
#include "affinity.hpp"
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <iostream>

namespace {
using namespace dt;
using namespace dt::net;
using Stream=beast::websocket::stream<Tls>;
using Time=Clock::time_point;
struct Sample {Time queued,initiated,done;};
struct Burst {
    Stream& wire;
    WsOrderCodec codec;
    WsWriteQueue writes{17};
    std::array<Sample,16> stamps{};
    unsigned head{},count{},early{},calls{};
    bool initiating{},batch{};
    unsigned issued{};
    Outbox queue;
    explicit Burst(Stream& s):wire(s),codec(Market(Venue::okx_spot),Rules{.inst_id_code=1234}) {}
    void send() {
        ++calls;
        auto rows=queue.next(batch ? safety::batch_size : 1);
        issued=rows.size();
        writes.push([&](auto& msg){
            if (issued>1) {
                if (!codec.placements(msg,"b1",rows)) std::abort();
            } else codec.encode(msg,Action::place,rows.front().order,1700000000000);
        });
        queue.pop(issued);
        initiating=true;
        auto complete=[this](auto ec,std::size_t) {
            auto t3=Clock::now();
            if (ec) std::abort();
            if (initiating) ++early;
            for (unsigned i=0;i<issued;++i) stamps[head++].done=t3;
            writes.complete(t3);
            if (queue.size()) send();
        };
        wire.async_write(asio::buffer(writes.front()),complete);
        auto t2c=Clock::now();
        for (unsigned i=0;i<issued;++i) stamps[head+i].initiated=t2c;
        initiating=false;
    }
    void submit(unsigned n) {
        head=count=0;
        for (unsigned i=0;i<n;++i) {
            Order o{"dt000000000000000000000000",Side::buy,45000*unit,10000};
            o.id.back()="0123456789abcdef"[i];
            stamps[i].queued=Clock::now();
            ++count;
            if (!queue.push(Action::place,o,stamps[i].queued,1700000001500)) std::abort();
            if (writes.empty()) send();
        }
    }
};
}
int main(int argc,char** argv) {
    if (argc!=5) return 2;
    auto rounds=std::stoul(argv[3]);
    auto mask=profile::affinity();
    auto cpus=profile::allowed_cpus(CPU_COUNT(&mask)>1 ? 2 : 1);
    asio::io_context remote;
    ssl::context tls(ssl::context::tls_server);
    tls.use_certificate_chain_file(argv[1]);
    tls.use_private_key_file(argv[2],ssl::context::pem);
    tcp::acceptor acceptor(remote,{asio::ip::address_v4::loopback(),0});
    auto endpoint=acceptor.local_endpoint();
    auto peer=std::async(std::launch::async,[&]{
        profile::pin(cpus.back());
        Stream server(remote,tls);
        acceptor.accept(beast::get_lowest_layer(server).socket());
        server.next_layer().handshake(ssl::stream_base::server);
        server.accept();
        unsigned orders=0;
        beast::flat_static_buffer<8192> frame;
        while (orders<(rounds+16)*31) {
            server.read(frame);
            auto raw=frame.data();
            std::string_view text(static_cast<const char*>(raw.data()),raw.size());
            while (true) {
                auto offset=text.find("clOrdId");
                if (offset==text.npos) break;
                ++orders;
                text.remove_prefix(offset+7);
            }
            frame.consume(raw.size());
        }
        return orders;
    });
    profile::pin(cpus[0]);
    Context client;
    client.tls.load_verify_file(argv[1]);
    Stream socket(client.io,client.tls);
    socket.next_layer().set_verify_callback(ssl::host_name_verification("127.0.0.1"));
    auto& tcp=beast::get_lowest_layer(socket).socket();
    tcp.connect(endpoint);
    tcp.set_option(asio::ip::tcp::no_delay(true));
    socket.next_layer().handshake(ssl::stream_base::client);
    socket.handshake("127.0.0.1","/");
    socket.text(true);
    Burst burst(socket);
    burst.batch=std::string_view(argv[4])=="batch";
    beast::flat_buffer inbox;
    socket.async_read(inbox,[](auto,auto){});
    for (unsigned n:{1,2,4,8,16}) {
        std::vector<profile::Histogram<>> q(n),done(n);
        for (unsigned round=0;round<rounds+16;++round) {
            asio::post(client.io,[&burst,n]{burst.submit(n);});
            burst.head=0;
            while (burst.head<n) if (!client.io.run_one()) std::abort();
            if (round<16) continue;
            for (unsigned i=0;i<n;++i) {
                auto s=burst.stamps[i];
                q[i].add((s.initiated-s.queued).count());
                done[i].add((s.done-s.initiated).count());
            }
        }
        for (unsigned i=0;i<n;++i) {
            auto key=std::to_string(n)+"-"+std::to_string(i+1);
            q[i].print(std::cout,key,"t2q-t2c");
            done[i].print(std::cout,key,"t2c-t3");
        }
    }
    std::cout<<"WRITES count="<<burst.calls<<" inline="<<burst.early<<" orders="<<peer.get()<<'\n';
}

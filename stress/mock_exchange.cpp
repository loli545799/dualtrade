#include "runtime/affinity.hpp"
#include "playback.hpp"
#include "venue.hpp"
#include <boost/asio/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <csignal>

namespace lab {
namespace asio=boost::asio;
namespace beast=boost::beast;
namespace http=beast::http;
using tcp=asio::ip::tcp;
using Tls=asio::ssl::stream<tcp::socket>;
struct Peer {
    beast::websocket::stream<Tls> ws;
    beast::flat_static_buffer<32768> data;
    unsigned symbol{},lane{},generation{};
    bool login{},orders{},closed{};
    explicit Peer(Tls&& socket):ws(std::move(socket)) {ws.text(true);}
    bool send(View msg) {
        if (closed) return false;
        beast::error_code ec;
        ws.write(asio::buffer(msg),ec);
        if (ec) closed=true;
        return !ec;
    }
};
struct Server {
    Playback replay;
    VenueModel venue;
    Log<Sample> sends;
    struct Later {Ns due;Peer* to;Buffer msg;};
    std::vector<Later> waiting;
    unsigned first{},last{};
    asio::io_context io{1};
    asio::ssl::context tls{asio::ssl::context::tls_server};
    tcp::acceptor acceptor{io,tcp::endpoint(asio::ip::address_v4::loopback(),0)};
    std::vector<std::unique_ptr<Peer>> peers;
    Peer* routes[8][4][2]{};
    Peer* orders[8]{};
    Ns start{},end{};
    double began{};
    unsigned subscriptions{};
    bool stop{},writing{},injected_close{};
    unsigned disconnect;
    explicit Server(Args& args):replay(args),venue(args),sends(replay.capacity()),
        waiting(venue.delay ? 4096 : 1),writing(args.num("--private",0,1)),disconnect(args.num("--disconnect",0,1000000)) {
        tls.use_certificate_file(std::string(args.get("--cert")),asio::ssl::context::pem);
        tls.use_private_key_file(std::string(args.get("--key")),asio::ssl::context::pem);
        args.finish();
    }
    void notify(unsigned s,View data,bool) {
        auto dest=orders[s];
        if (!dest || dest->closed) return;
        if (!venue.delay) dest->send(data);
        else if (last-first==waiting.size()) ++venue.errors;
        else {
            auto& item=waiting[last++%waiting.size()];
            item.to=dest;
            item.due=ns()+1000LL*venue.delay;
            item.msg=data;
        }
    }
    void handle(Peer& p,View data) {
        if (data=="ping") {p.send("pong");return;}
        unsigned char scratch[65536];
        json::monotonic_resource arena(scratch);
        boost::system::error_code ec;
        auto root=json::parse(data,ec,&arena);
        auto op=text(root,"op");
        auto args=wire::array(root,"args");
        if (ec || !args || args->empty()) {++venue.errors;return;}
        auto& arg=args->front();
        if (op=="login") {
            p.login=text(arg,"apiKey")=="loopback" && text(arg,"passphrase")=="fixture";
            if (!p.login) {++venue.errors;return;}
            p.send(R"({"event":"login","code":"0"})");
        } else if (op=="subscribe") {
            auto name=text(arg,"channel");
            auto s=std::find_if(venue.products.begin(),venue.products.end(),[&](auto& product){
                return product.market.symbol==text(arg,"instId");
            });
            if (s==venue.products.end()) {++venue.errors;return;}
            p.symbol=s-venue.products.begin();
            if (name=="orders" && p.login && writing) {
                p.orders=true;
                orders[p.symbol]=&p;
            } else {
                unsigned c=std::find(channels.begin(),channels.end(),name)-channels.begin();
                if (c>=4 || routes[p.symbol][c][p.lane]) {++venue.errors;return;}
                routes[p.symbol][c][p.lane]=&p;
                ++subscriptions;
            }
            p.send(R"({"event":"subscribe","arg":)"+json::serialize(arg)+"}");
        } else if (p.orders) {
            auto send=[this](unsigned s,View msg,bool ack){notify(s,msg,ack);};
            venue.request(p.symbol,p.generation,root,send);
        } else ++venue.errors;
    }
    void read(Peer& p) {
        auto cut=p.orders && venue.cut;
        p.ws.async_read_some(p.data,cut ? 80 : 32768,[this,&p](auto ec,std::size_t) {
            if (ec) {p.closed=true;return;}
            auto buf=p.data.data();
            View data(static_cast<const char*>(buf.data()),buf.size());
            bool full=p.ws.is_message_done();
            bool drop=full && p.orders && disconnect && venue.placements+1>=disconnect &&
                (data.find("\"op\":\"order\"")!=View::npos || data.find("\"op\":\"batch-orders\"")!=View::npos);
            if (full && !drop) {
                handle(p,data);
                p.data.consume(data.size());
            } else if (drop || (venue.cut && venue.placements+1>=venue.cut &&
                       data.find("\"op\":\"batch-orders\"")!=View::npos && data.size()>=320)) {
                std::cout<<"CUT at="<<ns()<<" bytes="<<data.size()<<std::endl;
                venue.cut=disconnect=0;
                injected_close=true;
                ++venue.faults;
                p.closed=true;
                beast::error_code ignored;
                beast::get_lowest_layer(p.ws).close(ignored);
                return;
            }
            if (!p.closed) read(p);
        });
    }
    // Snapshot outside the timed loop. Keep raw counters, reduce on CPU 0
    // only once the entire campaign has finished.
    static void counters(const char* path) {
        std::ifstream proc("/proc/stat");
        std::ofstream out(path);
        std::string line;
        for (int i=0;i<5 && std::getline(proc,line);++i)
            if (i) out<<line<<'\n';
        out.close();
        if (!out || !proc) throw std::runtime_error("CPU snapshot");
    }
    void accept(tcp::socket socket) {
        socket.set_option(tcp::no_delay(true));
        timeval timeout{5,0};
        for (int opt:{SO_RCVTIMEO,SO_SNDTIMEO})
            setsockopt(socket.native_handle(),SOL_SOCKET,opt,&timeout,sizeof timeout);
        Tls wire(std::move(socket),tls);
        beast::error_code ec;
        wire.handshake(asio::ssl::stream_base::server,ec);
        if (ec) return; // negative certificate probe
        beast::flat_buffer data;
        http::request<http::string_body> req;
        http::read(wire,data,req,ec);
        if (ec) return;
        if (beast::websocket::is_upgrade(req)) {
            auto& p=*peers.emplace_back(std::make_unique<Peer>(std::move(wire)));
            p.generation=peers.size();
            p.lane=req.target().ends_with("?lane=1");
            p.ws.accept(req);
            return read(p);
        }
        http::response<http::string_body> res{http::status::ok,11};
        res.keep_alive(false);
        if (req.target()=="/start") {
            if (start || subscriptions!=48) res.result(http::status::conflict);
            else {counters("window-start");start=ns()+20000000;began=cpu();}
        } else if (req.target()=="/stop") stop=true;
        else if (req.target()!="/probe") res.body()=venue.rest(req.target(),req.body());
        res.prepare_payload();
        http::write(wire,res);
    }
    void listen() {
        acceptor.async_accept([this](auto ec,tcp::socket socket) {
            if (!ec) accept(std::move(socket));
            if (!stop) listen();
        });
    }
    void step() {
        auto send=[this](unsigned s,View msg,bool ack){notify(s,msg,ack);};
        replay.emit([&](const Frame& f,unsigned lane,std::uint64_t seq,View data) {
            auto dest=routes[f.symbol][f.channel][lane];
            auto before=ns();
            bool ok=dest && dest->send(data);
            auto after=ns();
            if (ok) sends.push({before,after,seq,f.symbol,f.channel,lane,unsigned(data.size())});
            else {
                if (!injected_close && !venue.deliberate) ++venue.errors;
                end=after;
                counters("window-end");
                std::cout<<"PEER_CLOSED start="<<start<<" end="<<end<<std::endl;
            }
            if (!lane && writing) venue.market(f.symbol,f.channel,data,send);
        });
    }
    bool run() {
        listen();
        std::cout<<"READY port="<<acceptor.local_endpoint().port()<<std::endl;
        while (!stop) {
            while (first!=last && waiting[first%waiting.size()].due<=ns()) {
                auto& item=waiting[first++%waiting.size()];
                item.to->send(item.msg);
            }
            auto due=start && !end ? replay.next() : INT64_MAX;
            if (start && !end && (due==INT64_MAX || ns()-start>=due)) {
                if (replay.done()) {
                    end=ns();
                    counters("window-end");
                    std::cout<<"REPLAY start="<<start<<" end="<<end<<" cpu_s="<<cpu()-began<<std::endl;
                    for (auto& p:peers) if (!p->orders) p->send("END");
                } else step();
                io.poll_one();
            } else {
                auto wait=due==INT64_MAX ? 100000000LL : start+due-ns();
                if (first!=last) wait=std::min<long long>(wait,waiting[first%waiting.size()].due-ns());
                if (wait>50000) io.run_one_for(std::chrono::nanoseconds(wait-40000));
                else io.poll_one();
            }
        }
        sends.save("market.dtsend");
        std::cout<<"SENDS count="<<sends.used<<" loss="<<sends.lost<<" injected_drop="<<replay.dropped<<'\n';
        return venue.report() && !sends.lost;
    }
};
}
int main(int argc,char** argv) try {
    std::signal(SIGPIPE,SIG_IGN);
    dt::profile::pin(3);
    lab::Args args(argc,argv);
    return lab::Server(args).run()?0:1;
} catch (const std::exception& ex) {
    std::cerr<<"FAIL "<<ex.what()<<'\n';
    return 1;
}

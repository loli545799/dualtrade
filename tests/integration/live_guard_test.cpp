#include "adapters/okx/okx_group.hpp"
#include "dualtrade/runner.hpp"
#include "fixtures/fixtures.hpp"
#include <iostream>

using namespace dt;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("guard assertion "+std::to_string(__LINE__)); } while(false)

template<class F>
void rejected(F fn,std::string_view reason="live data") {
    try {fn();}
    catch(const std::exception& e) {
        CHECK(std::string_view(e.what()).find(reason)!=std::string_view::npos);
        return;
    }
    throw std::runtime_error("unsafe public-only operation accepted");
}

int main() {
    std::array demo_symbols{Symbol{Market(Venue::okx_swap)}};
    MultiOptions options;
    options.shadow=true;
    rejected([&]{run_multi(demo_symbols,options,&fixtures::keys);},"--shadow requires public multi");
    for (auto v:venues) {
        Market demo(v);
        auto live=demo.public_feed();
        CHECK(live.live_data() && !demo.live_data() && !live.same_instrument(demo));
        CHECK(demo.ws_port()=="443" && live.ws_host()!=demo.ws_host());
        Https public_http(live);
        PublicApi api(live,public_http);
        rejected([&]{Gateway gateway(api,fixtures::keys);});
        rejected([&]{sign(live,fixtures::keys,Action::account,{},fixtures::stamp);});
        rejected([&]{public_http.send(Request("/private"));});
        rejected([&]{public_http.send(Request(live.time_path(),"POST"));});
        rejected([&]{public_http.send(Request(live.quote_path(),"GET","body"));});
        Request signed_get(live.rules_path());
        signed_get.headers.emplace_back("X-Test","blocked");
        rejected([&]{public_http.send(signed_get);});
        Quote quote;
        CHECK(try_quote(live,fixtures::frames[fixtures::idx(v)],quote)==WireStatus::ok);
        CHECK(quote.source==live.key() && quote.source!=demo.key());
        auto rules=fixtures::filters(v);
        auto order=sample_order(live,rules,quote,ClientId(fixtures::id));
        rejected([&]{check_order(demo,order,rules,quote);},"quote instrument mismatch");
        if (!okx(v)) {
            CHECK(live.host()==(v==Venue::binance_um?"fapi.binance.com":"api.binance.com"));
            CHECK(live.ws_port()==(v==Venue::binance_um?"443":"9443"));
            continue;
        }
        CHECK(live.host()=="www.okx.com" && live.ws_host()=="ws.okx.com" && live.ws_port()=="443" &&
              live.ws_path()=="/ws/v5/public");
        okstream::Context ctx;
        okstream::Group group(ctx,live);
        rejected([&]{group.add("/ws/v5/private","",{});});
        rejected([&]{group.add("/ws/v5/public","",{},&fixtures::keys);});
        std::array symbols{Symbol{live}};
        rejected([&]{run_multi(symbols,{},&fixtures::keys);});
    }
    std::cout<<"PASS four public transports, credential, route, quote and order isolation\n";
}

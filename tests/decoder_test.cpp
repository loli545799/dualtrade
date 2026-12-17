#include "okx_scan.hpp"
#include "fixtures.hpp"
#include <boost/json.hpp>
#include <algorithm>
#include <fstream>
#include <iostream>
#include <random>
#include <vector>

namespace {
using namespace dt;
namespace json=boost::json;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("decoder assertion line "+std::to_string(__LINE__)); } while(false)

std::string rearrange(const json::value& value,std::mt19937_64& rng) {
    if (auto obj=value.if_object()) {
        std::vector<std::string> fields;
        for (auto& part:*obj)
            fields.push_back("\""+std::string(part.key())+"\" : "+rearrange(part.value(),rng));
        std::shuffle(fields.begin(),fields.end(),rng);
        std::string out="{";
        for (auto& field:fields) {
            if (out.size()>1) out+=",\n";
            out+=field;
        }
        return out+"}";
    }
    if (auto array=value.if_array(); array && array->size()==1 && array->front().is_object())
        return "[ "+rearrange(array->front(),rng)+" ]";
    return json::serialize(value);
}

std::string mutate(std::string s,std::mt19937_64& rng,unsigned i) {
    static constexpr std::string_view decimals[]{"0",".","-1","0.00","0.00000001","0.000000001","0.123456780",
        "1.",".2","0.01","1E-5","92233720368.54775807","92233720368.54775808","999999999999999999999",
        "001","0.123456789","1234.00000000","0.0000000100","423","2.000","1\\u002e5"};
    static constexpr std::string_view numbers[]{"-0","-1","1e30","18446744073709551615","18446744073709551616",
        "9223372036854775807","9223372036854775808","01","+1","null","1.5","\"-1\"","\"34\"","\"0\"","true","0"};
    auto pos=rng()%s.size();
    switch (i%8) {
        case 0: s[pos]^=char(1u<<(rng()%8)); break;
        case 1: s.resize(pos); break;
        case 2: return rearrange(json::parse(s),rng);
        case 3: s.insert(pos,rng()%7+1," \t\n\r"[rng()%4]); break;
        case 4: {
            auto p=s.find(rng()%2 ? "\"asks\":[[\"" : "\"bids\":[[\"");
            CHECK(p!=s.npos);
            p+=10;
            if (rng()%2) p=s.find('"',p)+3;
            s.replace(p,s.find('"',p)-p,decimals[rng()%std::size(decimals)]);
            break;
        }
        case 5: {
            auto p=s.find("\"seqId\":");
            CHECK(p!=s.npos);
            p+=8;
            s.replace(p,s.find_first_of(",}",p)-p,numbers[rng()%std::size(numbers)]);
            break;
        }
        case 6: s.insert(pos,1,char(rng())); break;
        case 7: {
            static constexpr std::string_view fields[]{R"("unknown":1,)",R"("event":"error",)",
                R"("arg":null,)",R"("data":[],)",R"("tag":[1,2],)"};
            if (rng()%2) s.insert(1,fields[rng()%std::size(fields)]);
            else s+=char(1+rng()%255);
            break;
        }
    }
    return s;
}

struct Sample {
    Market market;
    std::string quote;

    explicit Sample(const std::string& frame)
        :market(Market(Venue::okx_swap,base(frame)).public_feed()),quote(frame) {}
    static std::string base(const std::string& frame) {
        auto root=json::parse(frame);
        std::string inst(root.at("arg").at("instId").as_string());
        CHECK(inst.ends_with("-USDT-SWAP"));
        return inst.substr(0,inst.find('-'));
    }
};

WireStatus compare_quote(const Market& m,std::string_view s) {
    Quote a,b;
    auto expected=scan::dom_quote(m,s,a);
    auto observed=try_quote(m,s,b);
    CHECK(expected==observed);
    if (observed==WireStatus::ok) {
        CHECK(a.source==b.source && a.exchange_ms==b.exchange_ms && a.sequence==b.sequence);
        CHECK(a.bid==b.bid && a.ask==b.ask && a.bid_size==b.bid_size && a.ask_size==b.ask_size);
        CHECK(b.received!=Clock::time_point{});
    }
    return observed;
}

void quotes(const std::vector<Sample>& samples) {
    auto& market=samples.front().market;
    auto start=scan::quote_fallbacks;
    for (auto& sample:samples) CHECK(compare_quote(sample.market,sample.quote)==WireStatus::ok);
    CHECK(start==scan::quote_fallbacks);
    CHECK(compare_quote(market,"pong")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"subscribe"})")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"notice"})")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"error"})")==WireStatus::malformed);
    auto& frame=samples.front().quote;
    for (unsigned i=0;i<frame.size();++i)
        CHECK(compare_quote(market,std::string_view(frame).substr(0,i))==WireStatus::malformed);
    for (auto input:{"\"new\":3,","\"\\u0061rg\":{},","\"x\":1e3,"}) {
        auto before=scan::quote_fallbacks;
        compare_quote(market,frame.substr(0,1)+input+frame.substr(1));
#ifndef DT_DOM_ONLY
        CHECK(scan::quote_fallbacks==before+1);
#else
        CHECK(scan::quote_fallbacks==before);
#endif
    }
    std::mt19937_64 rng(7823181);
    unsigned valid=0;
    start=scan::quote_fallbacks;
    for (unsigned i=0;i<120000;++i) {
        auto& sample=samples[rng()%samples.size()];
        auto changed=mutate(sample.quote,rng,i);
        auto before=scan::quote_fallbacks;
        auto status=compare_quote(sample.market,changed);
        if (i%8==2) CHECK(status==WireStatus::ok && before==scan::quote_fallbacks);
        valid+=status==WireStatus::ok;
    }
    std::cout<<"BBO captured="<<samples.size()<<" mutations=120000 valid="<<valid
             <<" fallbacks="<<scan::quote_fallbacks-start<<'\n';
}
} // namespace

int main(int argc,char** argv) {
    CHECK(argc==2);
    std::ifstream in(argv[1]);
    std::vector<Sample> samples;
    for (std::string line;std::getline(in,line);) samples.emplace_back(line);
    CHECK(in.eof() && samples.size()>=300);
    quotes(samples);
}

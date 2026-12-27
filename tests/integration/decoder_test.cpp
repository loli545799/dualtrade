#include "adapters/okx/book_scan.hpp"
#include "fixtures/fixtures.hpp"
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
    std::string frame;

    explicit Sample(const std::string& line)
        :market(Market(Venue::okx_swap,base(line)).public_feed()),frame(line) {}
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

// Use the original quote as the oracle even when both decoders share a
// fallback. A repeated instrument ID must not change the decoded prices.
void check_quote_identity(const Sample& sample) {
    const auto& m=sample.market;
    const auto expected=parse_frame(m,sample.frame);
    CHECK(expected && expected->source==m.key());
    auto same=[&](const Quote& q) {
        CHECK(q.source==m.key() && q.sequence==expected->sequence && q.exchange_ms==expected->exchange_ms);
        CHECK(q.bid==expected->bid && q.ask==expected->ask);
        CHECK(q.bid_size==expected->bid_size && q.ask_size==expected->ask_size);
    };
    Quote q;
    CHECK(try_quote(m,sample.frame,q)==WireStatus::ok);
    same(q);
    auto root=json::parse(sample.frame);
    auto& row=root.at("data").as_array().at(0).as_object();
    row["instId"]=m.symbol;
    const auto valid=json::serialize(root);
    CHECK(try_quote(m,valid,q)==WireStatus::ok);
    same(q);
    auto decoded=parse_frame(m,valid);
    CHECK(decoded);
    same(*decoded);

    auto reject=[&] {
        const auto frame=json::serialize(root);
        CHECK(try_quote(m,frame,q)==WireStatus::malformed);
        same(q);
        try { (void)parse_frame(m,frame); } catch (const std::exception&) { return; }
        throw std::runtime_error("invalid BBO accepted");
    };
    row["instId"]=m.symbol+"X";
    reject();
    row["instId"]=nullptr;
    reject();
    row["instId"]=m.symbol;
    row["ts"]="0";
    reject();
}

void quotes(const std::vector<Sample>& samples) {
    auto& market=samples.front().market;
    auto start=scan::quote_fallbacks;
    for (auto& sample:samples) CHECK(compare_quote(sample.market,sample.frame)==WireStatus::ok);
    CHECK(start==scan::quote_fallbacks);
    for (const auto& sample:samples) check_quote_identity(sample);
    CHECK(compare_quote(market,"pong")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"subscribe"})")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"notice"})")==WireStatus::control);
    CHECK(compare_quote(market,R"({"event":"error"})")==WireStatus::malformed);
    auto& frame=samples.front().frame;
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
        auto changed=mutate(sample.frame,rng,i);
        auto before=scan::quote_fallbacks;
        auto status=compare_quote(sample.market,changed);
        if (i%8==2) CHECK(status==WireStatus::ok && before==scan::quote_fallbacks);
        valid+=status==WireStatus::ok;
    }
    std::cout<<"BBO captured="<<samples.size()<<" mutations=120000 valid="<<valid
             <<" fallbacks="<<scan::quote_fallbacks-start<<'\n';
}

WireStatus compare_book(const Market& m,std::string_view frame) {
    BookPacket a,b;
    auto t=Clock::now();
    auto expected=scan::dom_book(m,frame,a,t);
    auto observed=decode_book(m,frame,b,t);
    CHECK(observed==expected);
    if (observed==WireStatus::ok) {
        CHECK(a.prev==b.prev && a.next==b.next && a.ts==b.ts && a.received==b.received);
        CHECK(a.snapshot==b.snapshot && a.nb==b.nb && a.na==b.na && a.checksum==b.checksum);
        auto equal=[](const Level& x,const Level& y){
            return x.price==y.price && x.size==y.size && x.orders==y.orders;
        };
        CHECK(std::equal(a.bids.begin(),a.bids.begin()+a.nb,b.bids.begin(),equal));
        CHECK(std::equal(a.asks.begin(),a.asks.begin()+a.na,b.asks.begin(),equal));
    }
    return observed;
}

void books(const std::vector<Sample>& samples) {
    using enum WireStatus;
    auto start=scan::book_fallbacks;
    for (auto& sample:samples) CHECK(compare_book(sample.market,sample.frame)==ok);
    CHECK(start==scan::book_fallbacks);
    const Market market(Venue::okx_spot);
    CHECK(compare_book(market,"pong")==control);
    CHECK(compare_book(market,R"({"event":"notice"})")==control);
    CHECK(compare_book(market,R"({"event":"error"})")==malformed);
    std::string snapshot=R"({"data":[{"ts":"1","seqId":5,"prevSeqId":-1,"bids":[["3","1","0","14"]],"asks":[["4","1","0","3"]]}],"arg":{"instId":"BTC-USDT","channel":"books"},"action":"snapshot"})";
    CHECK(compare_book(market,snapshot)==ok);
    snapshot.replace(snapshot.find(R"(["3","1")"),8,R"(["3","0")");
    CHECK(compare_book(market,snapshot)==malformed);
    std::string prefix=R"({"data":[{"ts":1,"seqId":7,"prevSeqId":6,"bids":[)";
    std::string suffix=R"(],"asks":[]}],"arg":{"instId":"BTC-USDT","channel":"books"},"action":"update"})";
    for (unsigned i=0;i<800;++i) {
        if (i) prefix+=',';
        prefix+=R"(["3","1","0","2"])";
    }
    CHECK(compare_book(market,prefix+suffix)==ok);
    CHECK(compare_book(market,prefix+R"(,["3","1","0","2"])"+suffix)==malformed);
    std::mt19937_64 rng(334107);
    start=scan::book_fallbacks;
    unsigned valid=0;
    for (unsigned i=0;i<120000;++i) {
        auto& sample=samples[rng()%samples.size()];
        auto changed=mutate(sample.frame,rng,i);
        auto before=scan::book_fallbacks;
        auto status=compare_book(sample.market,changed);
        if (i%8==2) CHECK(status==ok && before==scan::book_fallbacks);
        valid+=status==ok;
    }
    std::cout<<"BOOKS captured="<<samples.size()<<" mutations=120000 valid="<<valid
             <<" fallbacks="<<scan::book_fallbacks-start<<'\n';
}

std::vector<Sample> load(const char* file) {
    std::ifstream in(file);
    std::vector<Sample> samples;
    for (std::string line;std::getline(in,line);) samples.emplace_back(line);
    CHECK(in.eof() && samples.size()>=300);
    return samples;
}
} // namespace

int main(int argc,char** argv) {
    CHECK(argc==3);
    quotes(load(argv[1]));
    books(load(argv[2]));
}

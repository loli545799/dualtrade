#pragma once
#include "capture.hpp"
#include <charconv>
#include <fstream>
#include <map>
#include <stdexcept>
#include <vector>

namespace lab {
using View=std::string_view;
struct Args {
    std::map<View,View> values;
    Args(int argc,char** argv) {
        if (!(argc%2)) throw std::invalid_argument("expected --option value");
        for (int i=1;i<argc;i+=2)
            if (!values.emplace(argv[i],argv[i+1]).second) throw std::invalid_argument("duplicate option");
    }
    View get(View key,View fallback={}) {
        auto item=values.extract(key);
        if (item.empty() && fallback.empty()) throw std::invalid_argument("missing "+std::string(key));
        return item ? item.mapped() : fallback;
    }
    unsigned num(View key,unsigned fallback,unsigned max,unsigned min=0) {
        if (!values.contains(key)) return fallback;
        auto s=get(key);
        unsigned n{};
        auto [p,ec]=std::from_chars(s.begin(),s.end(),n);
        if (ec!=std::errc{} || p!=s.end() || n>max || n<min) throw std::invalid_argument(std::string(key));
        return n;
    }
    void finish() const {
        if (!values.empty()) throw std::invalid_argument("unknown option "+std::string(values.begin()->first));
    }
};

// Same key and clock on both ends. t0/t2 at client, call/return at mock.
struct Sample {
    std::int64_t first,last;
    std::uint64_t seq;
    unsigned symbol,channel,lane,bytes;
};
static_assert(sizeof(Sample)==40);
template<class T> struct Log {
    std::vector<T> rows;
    std::size_t used{},lost{};
    explicit Log(std::size_t capacity):rows(capacity) {}
    void push(const T& value) noexcept {
        if (used==rows.size()) ++lost;
        else rows[used++]=value;
    }
    void save(const std::string& path) const {
        std::ofstream file(path,std::ios::binary);
        file.exceptions(std::ios::badbit|std::ios::failbit);
        file.write(reinterpret_cast<const char*>(rows.data()),sizeof(T)*used);
        file.close();
    }
};
inline double cpu() {
    timespec value{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID,&value);
    return value.tv_sec+value.tv_nsec*1e-9;
}
} // namespace lab

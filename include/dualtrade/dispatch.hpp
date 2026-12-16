#pragma once
#include "spsc.hpp"
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace dt {
// Static placement. Weights must describe a preceding window or a configured
// workload. Never change a live instrument's owner with outstanding events.
template<std::size_t N>
std::array<unsigned,N> assign_shards(const std::array<unsigned,N>& weights, unsigned workers) {
    if (!workers || workers > N) throw std::invalid_argument("invalid shard count");
    std::array<unsigned,N> order{}, owners{};
    std::array<std::uint64_t,N> load{};
    for (unsigned i=0; i<N; ++i) order[i]=i;
    std::sort(order.begin(),order.end(),[&](unsigned a, unsigned b) {
        return weights[a]!=weights[b] ? weights[a]>weights[b] : a<b;
    });
    for (auto id:order) {
        const auto lane=std::min_element(load.begin(),load.begin()+workers)-load.begin();
        owners[id]=static_cast<unsigned>(lane);
        load[lane]+=weights[id];
    }
    return owners;
}

// Producer-only FIFO in front of one SPSC lane. No bypass of a pending
// prefix, including when the consumer makes space during a partial flush.
template<class T, std::size_t Limit>
class PendingBatch {
    static_assert(Limit>0);
    static constexpr auto storage=std::bit_ceil(Limit);
    std::array<T,storage> data_{};
    std::size_t begin_{}, size_{};
public:
    std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool stage(const T& task) noexcept {
        if (size_==Limit) return false;
        data_[(begin_+size_)&(storage-1)]=task;
        ++size_;
        return true;
    }
    template<std::size_t Capacity>
    std::size_t flush(SpscRing<T,Capacity>& queue) noexcept {
        if (!size_) return 0;
        const auto count=std::min(size_,storage-begin_);
        const auto sent=queue.try_push_bulk({data_.data()+begin_,count});
        size_-=sent;
        begin_=size_ ? (begin_+sent)&(storage-1) : 0;
        return sent;
    }
};

// Only the producer touches this object. Attach one distinct ring per worker
// during setup. The rings must outlive the dispatcher. Drain before stopping.
template<class T, std::size_t Capacity, std::size_t Limit>
class BufferedDispatcher {
    struct Lane {
        SpscRing<T,Capacity>* queue;
        PendingBatch<T,Limit> pending;
    };
    std::vector<Lane> lanes_;
    const std::size_t admission_;
    std::size_t queued_{}, peak_{}, commits_{};
public:
    explicit BufferedDispatcher(std::size_t admission=Limit) : admission_(admission) {
        if (!admission || admission>Limit) throw std::invalid_argument("invalid pending limit");
    }
    BufferedDispatcher(const BufferedDispatcher&)=delete;
    BufferedDispatcher& operator=(const BufferedDispatcher&)=delete;
    void attach(SpscRing<T,Capacity>& queue) {
        for (const auto& lane:lanes_)
            if (lane.queue==&queue) throw std::invalid_argument("duplicate lane");
        lanes_.push_back({&queue,{}});
    }
    // False leaves ownership with the caller, who must retry this exact item.
    [[nodiscard]] bool try_stage(unsigned lane, const T& task) {
        auto& q=lanes_.at(lane).pending;
        if (q.size()>=admission_ || !q.stage(task)) return false;
        ++queued_;
        peak_=std::max(peak_,q.size());
        return true;
    }
    // One contiguous prefix per lane per sweep. A full lane cannot block peers.
    std::size_t flush() noexcept {
        const auto before=queued_;
        for (auto& lane:lanes_) {
            const auto sent=lane.pending.flush(*lane.queue);
            queued_-=sent;
            commits_+=(sent!=0);
        }
        return before-queued_;
    }
    std::size_t queued() const noexcept { return queued_; }
    std::size_t peak() const noexcept { return peak_; }
    std::size_t commits() const noexcept { return commits_; }
};
} // namespace dt

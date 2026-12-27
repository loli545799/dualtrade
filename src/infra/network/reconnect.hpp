#pragma once
#include "dualtrade/depth.hpp"
#include <boost/system/system_error.hpp>
#include <algorithm>
#include <random>

namespace dt {
// Equal jitter avoids a fleet reconnecting at exactly the same instant.
inline std::chrono::milliseconds retry_delay(unsigned attempt, unsigned entropy) {
    const unsigned ceiling=250u << std::min(attempt,4u);
    return std::chrono::milliseconds(ceiling/2+entropy%(ceiling/2+1));
}
inline std::chrono::milliseconds retry_delay(unsigned attempt) {
    thread_local std::minstd_rand rng(std::random_device{}());
    return retry_delay(attempt,rng());
}

// Both feeds form a single session. Invalidate it even on the last failure
// and on non-retryable errors. Successful consumer-initiated stops return normally.
template<class Run, class Wait>
void run_feed(DepthBook& book, const FeedHandler& handler, unsigned retries, Run run, Wait wait) {
    auto disconnect=[&] {
        book.reset();
        if (handler.disconnected) handler.disconnected();
    };
    for (unsigned attempt=0;;++attempt) {
        try {
            run();
            return;
        } catch (const SequenceGap&) {
            disconnect();
            if (attempt>=retries) throw;
        } catch (const boost::system::system_error&) {
            disconnect();
            if (attempt>=retries) throw;
        } catch (...) {
            disconnect();
            throw;
        }
        wait(attempt);
    }
}
} // namespace dt

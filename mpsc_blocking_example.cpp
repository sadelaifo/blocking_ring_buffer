// Multi-producer / single-consumer demo for BlockingRingBuffer.
//
// Same workload as mpsc_example.cpp, but the consumer BLOCKS on an EventCount
// when the queue is empty instead of spinning. Producers stay lock-free and
// only pay a cheap Notify() per push; the consumer parks until woken.
//
// Build:
//   g++   -std=c++17 -O2 -pthread mpsc_blocking_example.cpp -o mpsc_blocking_example
//   clang++ -std=c++17 -O2 -pthread mpsc_blocking_example.cpp -o mpsc_blocking_example
//   cl /std:c++17 /O2 /EHsc mpsc_blocking_example.cpp        (MSVC)

#include "blocking_ring_buffer.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

namespace {

constexpr int kProducers = 4;
constexpr int kItemsPerProducer = 250'000;
constexpr std::size_t kCapacity = 1024;  // must be a power of two

struct Item {
    int producerId;
    std::int64_t value;
};

}  // namespace

int main() {
    BlockingRingBuffer<Item> queue(kCapacity);

    // ---- Producers ---------------------------------------------------------
    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([p, &queue] {
            for (int i = 0; i < kItemsPerProducer; ++i) {
                queue.Push(Item{p, i});  // back-pressure if full, then notify
            }
        });
    }

    // ---- Single consumer ---------------------------------------------------
    std::thread consumer([&queue] {
        std::int64_t totalCount = 0;
        std::int64_t checksum = 0;
        std::vector<std::int64_t> perProducer(kProducers, 0);

        Item item;
        // PopWait blocks while empty; returns false only once Stop() is called
        // AND the queue is fully drained.
        while (queue.PopWait(item)) {
            ++totalCount;
            checksum += item.value;
            ++perProducer[item.producerId];
        }

        const std::int64_t expectedCount =
            static_cast<std::int64_t>(kProducers) * kItemsPerProducer;
        // Each producer pushes values 0..N-1, summing to N*(N-1)/2.
        const std::int64_t perProducerSum =
            static_cast<std::int64_t>(kItemsPerProducer) * (kItemsPerProducer - 1) / 2;
        const std::int64_t expectedChecksum = perProducerSum * kProducers;

        std::cout << "consumed items : " << totalCount
                  << " (expected " << expectedCount << ")\n";
        std::cout << "checksum       : " << checksum
                  << " (expected " << expectedChecksum << ")\n";
        for (int p = 0; p < kProducers; ++p) {
            std::cout << "  producer " << p << " -> " << perProducer[p]
                      << " items\n";
        }
        std::cout << (totalCount == expectedCount && checksum == expectedChecksum
                          ? "RESULT: OK\n"
                          : "RESULT: MISMATCH\n");
    });

    const auto start = std::chrono::steady_clock::now();
    for (auto& t : producers) t.join();
    queue.Stop();  // producers done -> consumer drains remaining, then exits
    consumer.join();
    const auto elapsed = std::chrono::steady_clock::now() - start;

    const double ms =
        std::chrono::duration_cast<std::chrono::duration<double, std::milli>>(elapsed)
            .count();
    std::cout << "elapsed        : " << ms << " ms\n";
    return 0;
}

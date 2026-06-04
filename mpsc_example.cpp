// Multi-producer / single-consumer demo for RingBuffer.
//
// Several producer threads push monotonically tagged items into a shared
// ring buffer. One consumer thread drains them, summing and counting what it
// receives so we can verify nothing was lost or duplicated.
//
// Build:
//   g++   -std=c++17 -O2 -pthread mpsc_example.cpp -o mpsc_example
//   clang++ -std=c++17 -O2 -pthread mpsc_example.cpp -o mpsc_example
//   cl /std:c++17 /O2 /EHsc mpsc_example.cpp        (MSVC)

#include "ring_buffer.hpp"

#include <atomic>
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
    RingBuffer<Item> queue(kCapacity);

    // Set to true once every producer has finished enqueueing.
    std::atomic<bool> producers_done{false};

    // ---- Producers ---------------------------------------------------------
    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([p, &queue] {
            for (int i = 0; i < kItemsPerProducer; ++i) {
                Item item{p, i};
                // Spin until there's room (back-pressure without dropping).
                while (!queue.TryPush(item)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    // ---- Single consumer ---------------------------------------------------
    std::thread consumer([&queue, &producers_done] {
        std::int64_t total_count = 0;
        std::int64_t checksum = 0;
        std::vector<std::int64_t> per_producer(kProducers, 0);

        Item item;
        for (;;) {
            if (queue.TryPop(item)) {
                ++total_count;
                checksum += item.value;
                ++per_producer[item.producerId];
            } else if (producers_done.load(std::memory_order_acquire)) {
                // `producers_done` is published only after every producer has
                // joined, so no more pushes can occur. A failed try_pop now
                // means the buffer is truly drained -> we're finished.
                break;
            } else {
                std::this_thread::yield();
            }
        }

        const std::int64_t expected_count =
            static_cast<std::int64_t>(kProducers) * kItemsPerProducer;
        // Each producer pushes values 0..N-1, summing to N*(N-1)/2.
        const std::int64_t per_producer_sum =
            static_cast<std::int64_t>(kItemsPerProducer) * (kItemsPerProducer - 1) / 2;
        const std::int64_t expected_checksum = per_producer_sum * kProducers;

        std::cout << "consumed items : " << total_count
                  << " (expected " << expected_count << ")\n";
        std::cout << "checksum       : " << checksum
                  << " (expected " << expected_checksum << ")\n";
        for (int p = 0; p < kProducers; ++p) {
            std::cout << "  producer " << p << " -> " << per_producer[p]
                      << " items\n";
        }
        std::cout << (total_count == expected_count && checksum == expected_checksum
                          ? "RESULT: OK\n"
                          : "RESULT: MISMATCH\n");
    });

    const auto start = std::chrono::steady_clock::now();
    for (auto& t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    consumer.join();
    const auto elapsed = std::chrono::steady_clock::now() - start;

    const double ms =
        std::chrono::duration_cast<std::chrono::duration<double, std::milli>>(elapsed)
            .count();
    std::cout << "elapsed        : " << ms << " ms\n";
    return 0;
}

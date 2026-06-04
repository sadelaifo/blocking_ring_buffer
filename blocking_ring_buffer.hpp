#pragma once

// A blocking MPSC façade over the lock-free RingBuffer, using an EventCount so
// the consumer can sleep when the queue is empty without forcing a mutex onto
// the producers' fast path.
//
//   - Producers call TryPush()/Push(): a lock-free enqueue followed by a cheap
//     Notify() (one atomic add unless the consumer is actually parked).
//   - The single consumer calls PopWait(), which blocks until an item arrives
//     or Stop() is called and the queue has drained.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <utility>

#include "event_count.hpp"
#include "ring_buffer.hpp"

template <typename T>
class BlockingRingBuffer {
public:
    explicit BlockingRingBuffer(std::size_t capacity) : m_queue(capacity) {}

    BlockingRingBuffer(const BlockingRingBuffer&) = delete;
    BlockingRingBuffer& operator=(const BlockingRingBuffer&) = delete;

    // Non-blocking enqueue + wake. Returns false if the queue is full.
    // Safe to call from multiple producer threads.
    template <typename U>
    bool TryPush(U&& value) {
        if (!m_queue.TryPush(std::forward<U>(value))) {
            return false;
        }
        m_events.Notify();
        return true;
    }

    // Enqueue with spin back-pressure when full, then a single wake.
    // Safe to call from multiple producer threads.
    template <typename U>
    void Push(U&& value) {
        // RingBuffer::TryPush only consumes `value` on success (on a full
        // buffer it returns before constructing the element), so forwarding on
        // every attempt is safe: failed attempts leave `value` untouched, and
        // only the successful attempt moves it.
        while (!m_queue.TryPush(std::forward<U>(value))) {
            std::this_thread::yield();
        }
        m_events.Notify();
    }

    // Blocks until an item is available, or Stop() has been called and the
    // queue is drained. Fills `out` and returns true on success; returns false
    // once stopped and empty. SINGLE-CONSUMER ONLY.
    bool PopWait(T& out) {
        for (;;) {
            if (m_queue.TryPop(out)) {
                return true;
            }
            const std::uint32_t key = m_events.PrepareWait();
            // Re-check after registering: an item (or Stop) may have landed
            // between the failed TryPop and PrepareWait. The captured epoch
            // makes any notify in this window short-circuit Wait() below.
            if (m_queue.TryPop(out)) {
                m_events.CancelWait();
                return true;
            }
            if (m_stop.load(std::memory_order_acquire)) {
                m_events.CancelWait();
                return false;  // stopped and drained
            }
            m_events.Wait(key);
        }
    }

    // Non-blocking dequeue. SINGLE-CONSUMER ONLY.
    bool TryPop(T& out) { return m_queue.TryPop(out); }

    // Discards all currently-available elements (running their destructors) and
    // returns how many were removed. Like TryPop/PopWait this is a consumer-side
    // drain: call it from the single consumer thread only. Producers may keep
    // pushing concurrently, so the queue is only momentarily empty. No wakeup is
    // issued -- clearing removes items, it never makes new ones available.
    std::size_t Clear() { return m_queue.Clear(); }

    // Signals shutdown: makes PopWait() return false once the queue drains, and
    // wakes the consumer if it is parked. Call after all producers have
    // finished so no items are stranded behind the stop.
    void Stop() {
        m_stop.store(true, std::memory_order_release);
        m_events.NotifyAll();
    }

    std::size_t Capacity() const { return m_queue.Capacity(); }
    std::size_t SizeApprox() const { return m_queue.SizeApprox(); }

private:
    RingBuffer<T>     m_queue;
    EventCount        m_events;
    std::atomic<bool> m_stop{false};
};

#pragma once

// A bounded, lock-free ring buffer supporting multiple concurrent producers
// and (one or more) consumers. The design follows Dmitry Vyukov's well-known
// bounded MPMC queue: each cell carries a sequence number that is used to
// coordinate producers and consumers without locks.
//
// Capacity must be a power of two. The buffer never blocks: TryPush/TryPop
// return false when the buffer is full/empty respectively.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

template <typename T>
class RingBuffer {
public:
    // capacity must be a power of two and >= 2.
    explicit RingBuffer(std::size_t capacity)
        : m_capacity(capacity), m_mask(capacity - 1) {
        // Power-of-two check (and non-zero). Validate before allocating so a
        // bad argument leaves nothing to clean up.
        if (capacity < 2 || (capacity & m_mask) != 0) {
            throw std::invalid_argument("RingBuffer capacity must be a power of two >= 2");
        }
        // Constructs every Cell (and so every cell's atomic sequence member).
        m_buffer = std::make_unique<Cell[]>(capacity);
        for (std::size_t i = 0; i < m_capacity; ++i) {
            m_buffer[i].sequence.store(i, std::memory_order_relaxed);
        }
        m_enqueuePos.store(0, std::memory_order_relaxed);
        m_dequeuePos.store(0, std::memory_order_relaxed);
    }

    ~RingBuffer() {
        // Destroy any T payloads still in the cells (placement-new'd by TryPush).
        // m_buffer then frees the Cell array itself.
        Clear();
    }

    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;

    // Attempts to enqueue a value. Returns false if the buffer is full.
    // Safe to call from multiple producer threads concurrently.
    template <typename U>
    bool TryPush(U&& value) {
        Cell* cell;
        std::size_t pos = m_enqueuePos.load(std::memory_order_relaxed);
        for (;;) {
            cell = &m_buffer[pos & m_mask];
            std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
            if (diff == 0) {
                // Cell is free; try to claim this slot.
                if (m_enqueuePos.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
                // Lost the race, pos was updated; retry.
            } else if (diff < 0) {
                // Buffer is full.
                return false;
            } else {
                // Another producer advanced m_enqueuePos; reload and retry.
                pos = m_enqueuePos.load(std::memory_order_relaxed);
            }
        }
        ::new (&cell->storage) T(std::forward<U>(value));
        // Publish: consumer may now read this cell.
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Attempts to dequeue a value into `out`. Returns false if empty.
    // For MPSC, call this from a single consumer thread only.
    bool TryPop(T& out) {
        Cell* cell;
        std::size_t pos = m_dequeuePos.load(std::memory_order_relaxed);
        for (;;) {
            cell = &m_buffer[pos & m_mask];
            std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);
            if (diff == 0) {
                // Cell holds a value ready to consume; claim the slot.
                if (m_dequeuePos.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                // Buffer is empty.
                return false;
            } else {
                pos = m_dequeuePos.load(std::memory_order_relaxed);
            }
        }
        T* value = reinterpret_cast<T*>(&cell->storage);
        out = std::move(*value);
        value->~T();
        // Mark the cell free for a producer one lap ahead.
        cell->sequence.store(pos + m_mask + 1, std::memory_order_release);
        return true;
    }

    std::size_t Capacity() const { return m_capacity; }

    // Approximate size; only a snapshot under concurrency.
    std::size_t SizeApprox() const {
        std::size_t enq = m_enqueuePos.load(std::memory_order_relaxed);
        std::size_t deq = m_dequeuePos.load(std::memory_order_relaxed);
        return enq >= deq ? enq - deq : 0;
    }

    // Discards all currently-available elements, running each destructor, and
    // returns how many were removed. Producers may continue pushing during the
    // call; only elements published before/while draining are removed.
    //
    // Like TryPop, this acts on the consumer side: call it from the single
    // consumer thread only (do not run it concurrently with TryPop or another
    // Clear).
    std::size_t Clear() {
        std::size_t removed = 0;
        T tmp;
        while (TryPop(tmp)) {
            ++removed;
        }
        return removed;
    }

private:
    struct Cell {
        std::atomic<std::size_t> sequence;
        typename std::aligned_storage<sizeof(T), alignof(T)>::type storage;
    };

    // Avoid false sharing between the producer and consumer cursors.
    static constexpr std::size_t m_cacheLine = 64;

    const std::size_t m_capacity;
    const std::size_t m_mask;
    std::unique_ptr<Cell[]> m_buffer;

    alignas(m_cacheLine) std::atomic<std::size_t> m_enqueuePos;
    alignas(m_cacheLine) std::atomic<std::size_t> m_dequeuePos;
};

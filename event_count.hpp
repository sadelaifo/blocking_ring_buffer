#pragma once

// A portable event-count, after Dmitry Vyukov's design (same idea as Folly's
// EventCount). It lets a consumer block until "something happened" WITHOUT
// putting a mutex on the producer's fast path: Notify() is a single atomic add
// unless a consumer is actually parked, in which case it grabs the mutex only
// to signal the condition variable.
//
// Consumers use the prepare / re-check / wait protocol to avoid lost wakeups:
//
//     for (;;) {
//         if (TryConsume()) break;                 // fast path, no waiting
//         std::uint32_t key = ec.PrepareWait();    // register intent to sleep
//         if (TryConsume()) { ec.CancelWait(); break; }   // re-check
//         ec.Wait(key);                            // park until epoch advances
//     }
//
// The epoch captured by PrepareWait() is the guard. If a producer notifies in
// the window between the re-check and Wait(), the epoch has already advanced,
// so Wait() observes the change and returns immediately instead of sleeping.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>

class EventCount {
public:
    EventCount() : m_val(0) {}

    EventCount(const EventCount&) = delete;
    EventCount& operator=(const EventCount&) = delete;

    // Registers intent to wait and returns the current epoch key. Must be
    // paired with exactly one CancelWait() or Wait().
    std::uint32_t PrepareWait() {
        std::uint64_t prev = m_val.fetch_add(m_addWaiter, std::memory_order_acq_rel);
        return static_cast<std::uint32_t>(prev >> m_epochShift);
    }

    // Abandons a PrepareWait() without sleeping (the condition became true).
    void CancelWait() {
        m_val.fetch_sub(m_addWaiter, std::memory_order_seq_cst);
    }

    // Parks until the epoch advances past `key` (i.e. some producer notified).
    void Wait(std::uint32_t key) {
        std::unique_lock<std::mutex> lk(m_mutex);
        while (CurrentEpoch() == key) {
            m_cv.wait(lk);
        }
        lk.unlock();
        m_val.fetch_sub(m_addWaiter, std::memory_order_seq_cst);
    }

    // Advances the epoch and wakes one parked waiter, if any.
    void Notify() {
        std::uint64_t prev = m_val.fetch_add(m_addEpoch, std::memory_order_acq_rel);
        if (prev & m_waiterMask) {
            // A waiter is (or was just) parked: signal under the mutex so the
            // wakeup cannot be lost against its epoch check.
            std::lock_guard<std::mutex> lk(m_mutex);
            m_cv.notify_one();
        }
    }

    // Advances the epoch and wakes every parked waiter (used for shutdown).
    void NotifyAll() {
        std::uint64_t prev = m_val.fetch_add(m_addEpoch, std::memory_order_acq_rel);
        if (prev & m_waiterMask) {
            std::lock_guard<std::mutex> lk(m_mutex);
            m_cv.notify_all();
        }
    }

private:
    std::uint32_t CurrentEpoch() const {
        return static_cast<std::uint32_t>(
            m_val.load(std::memory_order_acquire) >> m_epochShift);
    }

    // m_val packs two counters: low 32 bits = number of waiters, high 32 bits
    // = epoch (bumped on every notify). A 32-bit epoch only ABA-wraps after
    // 2^32 notifies occur entirely within one waiter's prepare->wait window,
    // which is not a real concern.
    static constexpr unsigned      m_epochShift = 32;
    static constexpr std::uint64_t m_addWaiter  = 1;
    static constexpr std::uint64_t m_addEpoch   = std::uint64_t(1) << m_epochShift;
    static constexpr std::uint64_t m_waiterMask = m_addEpoch - 1;

    std::atomic<std::uint64_t> m_val;
    std::mutex                 m_mutex;
    std::condition_variable    m_cv;
};

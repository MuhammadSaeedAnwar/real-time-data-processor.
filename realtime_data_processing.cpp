// Real-time data stream processor (C++17)
//
// Producer threads simulate sensors pushing readings into a bounded queue.
// Worker threads pull readings, keep per-sensor rolling statistics and flag
// anomalies. A monitor thread prints throughput once per second.
// Ctrl+C (SIGINT) or SIGTERM triggers a clean shutdown.
//
// Build: g++ -std=c++17 -O2 -pthread -o realtime realtime_data_processing.cpp
// Run:   ./realtime [--sensors N] [--workers N] [--seconds N]

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

namespace {

std::atomic<bool> g_stop{false};

extern "C" void handle_signal(int) { g_stop.store(true); }

struct Reading {
    int sensor_id;
    double value;
    Clock::time_point created;
};

// Bounded multi-producer, multi-consumer queue.
// push() blocks when full (back-pressure); pop() returns nullopt once closed and empty.
class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity) : capacity_(capacity) {}

    bool push(Reading r) {
        std::unique_lock<std::mutex> lock(mu_);
        not_full_.wait(lock, [&] { return closed_ || items_.size() < capacity_; });
        if (closed_) return false;
        items_.push_back(r);
        not_empty_.notify_one();
        return true;
    }

    std::optional<Reading> pop() {
        std::unique_lock<std::mutex> lock(mu_);
        not_empty_.wait(lock, [&] { return closed_ || !items_.empty(); });
        if (items_.empty()) return std::nullopt;
        Reading r = items_.front();
        items_.pop_front();
        not_full_.notify_one();
        return r;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mu_);
        closed_ = true;
        not_full_.notify_all();
        not_empty_.notify_all();
    }

    std::size_t size() {
        std::lock_guard<std::mutex> lock(mu_);
        return items_.size();
    }

private:
    std::size_t capacity_;
    std::deque<Reading> items_;
    std::mutex mu_;
    std::condition_variable not_full_, not_empty_;
    bool closed_ = false;
};

// Running mean and variance (Welford's algorithm), one per sensor.
struct SensorStats {
    std::mutex mu;
    long long count = 0;
    double mean = 0.0, m2 = 0.0;
    double min = INFINITY, max = -INFINITY;
    long long anomalies = 0;

    // Returns true if the value is more than 4 standard deviations from the mean.
    bool update(double x) {
        std::lock_guard<std::mutex> lock(mu);
        bool anomaly = false;
        if (count > 30) {
            double sd = std::sqrt(m2 / (count - 1));
            if (sd > 0 && std::fabs(x - mean) > 4.0 * sd) anomaly = true;
        }
        ++count;
        double d = x - mean;
        mean += d / count;
        m2 += d * (x - mean);
        if (x < min) min = x;
        if (x > max) max = x;
        if (anomaly) ++anomalies;
        return anomaly;
    }
};

struct Metrics {
    std::atomic<long long> produced{0}, processed{0}, anomalies{0};
    std::atomic<long long> latency_ns_total{0};
};

void producer(int id, BoundedQueue& q, Metrics& m) {
    std::mt19937 rng(1234 + id);
    std::normal_distribution<double> noise(0.0, 1.0);
    std::uniform_real_distribution<double> spike_chance(0.0, 1.0);
    double base = 20.0 + id * 5.0;
    while (!g_stop.load()) {
        double v = base + noise(rng);
        if (spike_chance(rng) < 0.0005) v += 15.0;  // rare spike to exercise anomaly detection
        if (!q.push({id, v, Clock::now()})) break;
        m.produced.fetch_add(1, std::memory_order_relaxed);
    }
}

void worker(BoundedQueue& q, std::vector<SensorStats>& stats, Metrics& m) {
    while (auto r = q.pop()) {
        if (stats[r->sensor_id].update(r->value))
            m.anomalies.fetch_add(1, std::memory_order_relaxed);
        auto lat = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - r->created).count();
        m.latency_ns_total.fetch_add(lat, std::memory_order_relaxed);
        m.processed.fetch_add(1, std::memory_order_relaxed);
    }
}

void monitor(BoundedQueue& q, Metrics& m, int seconds) {
    long long last = 0;
    auto start = Clock::now();
    int elapsed = 0;
    while (!g_stop.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        ++elapsed;
        long long now = m.processed.load();
        std::cout << "[" << std::setw(3) << elapsed << "s] "
                  << std::setw(10) << (now - last) << " records/s  queue=" << q.size()
                  << "  anomalies=" << m.anomalies.load() << '\n' << std::flush;
        last = now;
        if (seconds > 0 && Clock::now() - start >= std::chrono::seconds(seconds)) g_stop.store(true);
    }
}

int arg_int(int argc, char** argv, const char* name, int fallback) {
    for (int i = 1; i + 1 < argc; ++i)
        if (std::strcmp(argv[i], name) == 0) return std::atoi(argv[i + 1]);
    return fallback;
}

}  // namespace

int main(int argc, char** argv) {
    int n_sensors = arg_int(argc, argv, "--sensors", 4);
    int n_workers = arg_int(argc, argv, "--workers", 2);
    int seconds = arg_int(argc, argv, "--seconds", 0);  // 0 = run until Ctrl+C
    if (n_sensors < 1 || n_workers < 1) {
        std::cerr << "--sensors and --workers must be at least 1\n";
        return 1;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    BoundedQueue queue(10000);
    std::vector<SensorStats> stats(n_sensors);
    Metrics metrics;

    std::cout << "Starting: " << n_sensors << " sensors, " << n_workers << " workers"
              << (seconds > 0 ? ", " + std::to_string(seconds) + "s run" : ", Ctrl+C to stop") << '\n';

    auto start = Clock::now();
    std::vector<std::thread> producers, workers;
    for (int i = 0; i < n_sensors; ++i) producers.emplace_back(producer, i, std::ref(queue), std::ref(metrics));
    for (int i = 0; i < n_workers; ++i) workers.emplace_back(worker, std::ref(queue), std::ref(stats), std::ref(metrics));
    std::thread mon(monitor, std::ref(queue), std::ref(metrics), seconds);

    mon.join();
    queue.close();  // wakes blocked producers; workers drain what is left, then exit
    for (auto& t : producers) t.join();
    for (auto& t : workers) t.join();

    double secs = std::chrono::duration<double>(Clock::now() - start).count();
    long long processed = metrics.processed.load();
    std::cout << "\nShutdown complete.\n"
              << "Processed " << processed << " records in " << std::fixed << std::setprecision(2) << secs
              << "s (" << static_cast<long long>(processed / secs) << " records/s avg)\n"
              << "Avg queue latency: "
              << (processed ? metrics.latency_ns_total.load() / processed / 1000.0 : 0.0) << " us\n\n"
              << "sensor      count       mean     min      max   anomalies\n";
    for (int i = 0; i < n_sensors; ++i) {
        auto& s = stats[i];
        std::cout << std::setw(6) << i << std::setw(11) << s.count << std::setw(11) << s.mean
                  << std::setw(8) << s.min << std::setw(9) << s.max << std::setw(12) << s.anomalies << '\n';
    }
    return 0;
}

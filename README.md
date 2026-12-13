# Real-Time Data Stream Processor (C++17)

[![C++ CI](https://github.com/MuhammadSaeedAnwar/real-time-data-processor./actions/workflows/ci.yml/badge.svg)](https://github.com/MuhammadSaeedAnwar/real-time-data-processor./actions/workflows/ci.yml)

A small multithreaded stream processor. Simulated sensors push readings into a bounded queue, worker threads compute running statistics and flag anomalies, and a monitor thread reports throughput every second. One file, standard library only.

## How it works

```
 producers (1 per sensor) ──push──▶ bounded queue (10,000) ──pop──▶ workers
                                     blocks when full                 │
                                                                      ▼
                       monitor thread ◀── atomic counters ◀── per-sensor stats
```

- **Bounded MPMC queue** built on `std::mutex` and two `std::condition_variable`s. Producers block when it is full, which gives back-pressure instead of unbounded memory growth.
- **Per-sensor statistics** using Welford's online algorithm (mean, variance, min, max) in constant memory.
- **Anomaly detection:** a reading more than 4 standard deviations from that sensor's running mean is flagged. The simulator injects rare spikes so you can see it work.
- **Throughput and latency** tracked with lock-free `std::atomic` counters.
- **Clean shutdown** on Ctrl+C or SIGTERM: the signal sets an atomic flag, the queue is closed, workers drain what is left, and every thread is joined before the final report.

## Build and run

Linux or macOS, any compiler with C++17:

```bash
g++ -std=c++17 -O2 -pthread -o realtime realtime_data_processing.cpp
./realtime                      # runs until Ctrl+C
./realtime --seconds 5          # fixed-length run
./realtime --sensors 8 --workers 4
```

## Sample output

From a 3-second run on a cloud VM (numbers depend on your machine):

```
Starting: 4 sensors, 2 workers, 3s run
[  1s]    2428219 records/s  queue=5445  anomalies=1226
[  2s]    2332971 records/s  queue=3686  anomalies=2522
[  3s]    2834266 records/s  queue=4586  anomalies=3951

Shutdown complete.
Processed 7600265 records in 3.00s (2531405 records/s avg)
Avg queue latency: 2369.24 us

sensor      count       mean     min      max   anomalies
     0    1880333      20.01   14.97    38.63        1014
     1    1884665      25.01   20.15    43.09         992
     2    2042992      30.01   25.27    48.43        1018
     3    1792275      35.01   29.66    53.16         928
```

## Testing

CI builds with `-Wall -Wextra`, runs the program, then rebuilds with ThreadSanitizer (`-fsanitize=thread`) and runs it again to catch data races.

## Possible next steps

- Replace the mutex queue with a lock-free ring buffer and compare throughput
- Read real input (UDP socket or a CSV replay) instead of simulated sensors
- Export metrics in Prometheus format

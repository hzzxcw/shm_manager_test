# High-Performance MPMC Shared Memory Ring Buffer

This project provides a suite of lock-free, shared-memory-based ring buffers designed for high-throughput, low-latency inter-process communication (IPC) in C++.

## Core Components

### 1. `SharedRingBuffer` (MPMC)
- **Mode**: Multi-Producer, Multi-Consumer.
- **Data**: Fixed-size slots (POD types).
- **Algorithm**: Standard lock-free slot-based ring buffer using sequence numbers for synchronization.
- **Use Case**: Work stealing or load balancing across multiple processes.

### 2. `MulticastRingBuffer` (Broadcast)
- **Mode**: Multi-Producer, Multi-Consumer (Multicast/Broadcast).
- **Feature**: Every consumer receives every message.
- **Registration**: Dynamic consumer registration up to `MaxConsumers`.
- **Safety**: Producer blocks or returns false if any slow consumer would cause data to be overwritten.

### 3. `MulticastByteRingBuffer` (Variable-Length)
- **Mode**: Multi-Producer (one at a time), Multi-Consumer (Broadcast).
- **Data**: Variable-length byte stream.
- **Performance**: Provides a **Zero-Copy** API (`reserve`/`commit`) for direct writing into shared memory.
- **Bandwidth**: Capable of reaching >4 GB/s on modern systems.

### 4. `ShmService` & `ShmManager`
- **Abstraction**: Encapsulates Boost.Interprocess complexity.
- **Service Mode**: `shm_manager` can run as a persistent service, ensuring shared memory segments are cleaned up properly on termination (SIGINT/SIGTERM).

## Performance Results

Tested on local environment (macOS ARM64):
- **Slot-based Multicast**: ~25 M ops/sec producer throughput.
- **Byte Stream (Zero-copy)**: ~15 M messages/sec, **~4.4 GB/s bandwidth**.

## Prerequisites

- C++17 Compiler (GCC, Clang, or MSVC)
- [Boost.Interprocess](https://www.boost.org/doc/libs/release/doc/html/interprocess.html)
- [xmake](https://xmake.io/) (Recommended)

## Build Instructions

Using xmake:
```bash
xmake build
```

## Quick Start

### 1. Start the SHM Service
```bash
./build/macosx/arm64/release/shm_manager service my_buffer 1024 multicast
```

### 2. Run a Consumer
```bash
./build/macosx/arm64/release/multicast_consumer 100000
```

### 3. Run the Producer
```bash
./build/macosx/arm64/release/multicast_producer 100000
```

## License
MIT

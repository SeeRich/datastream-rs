# datastream-rs
Generic processing pipeline

# Running under MacOs Instruments:
cargo instruments --release --example throughput_monitor -t time


# Optimizing:
* Add a condition variable to threaded buffer instead of thread sleeping?
* Profile
* Remove locking using unsafe Send + Sync markers?

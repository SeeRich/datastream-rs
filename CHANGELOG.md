# Changelog

## 0.3.0 (unreleased)

A redesign around one idea: a graph of stages on plain threads that can be edited while it runs.

- `Pipeline` owns the graph. Stages can be inserted, removed, replaced, connected and disconnected
  while blocks flow.
- `Source` and `Stage` replace `Processor`. Errors and panics end the pipeline and are reported by
  `wait`.
- `Block<T>` replaces `SharedBlock` and `WritableBlock`.
- `snapshot` shows the graph, counters and queue levels.
- `Queue` replaces `ThreadedBuffer`, `BufferOptions` and `WaitStrategy`. Queues can block or drop.
- No `unsafe` code. The broadcast ring is gone.
- New examples: live editing, a UDP source, and FFTs on the GPU.
- The licence is MIT.
- One benchmark (`just bench`) replaces the example programs and result files.

## 0.2.0

- Typed processor API and lock-free broadcast ring.

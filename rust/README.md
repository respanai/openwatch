# OpenWatch Rust SDK

Install the alpha.10 crate and Tokio in your project.

```bash
cargo add openwatch@=0.1.0-alpha.10
cargo add tokio --features macros,rt-multi-thread
```

Start with the [Rust quickstart](../docs/quickstart.md#rust) to watch a file. See the [crate README](openwatch-core/README.md) for live sources, local VP9, image sequences and the lower-level stream API.

## Ask a question

```rust
client.watch("entrance.mp4", "Is anyone here?", |r| {
    println!("{} {:?}", r.t, r.answers);
    true
}).await?;
```

A string asks a yes/no question. You can also pass `openwatch::Question::count("How many people?")` or a vector of questions.

# kixDB

A black-box clone of KX's kdb+ columnstore database and its q language (including qSQL), written in Rust. It runs as a
library, a shell, a server speaking kdb+ binary IPC, a desktop app, and a distributed cluster.

kixDB is an independent implementation of documented behavior. It is not affiliated with KX, covers a subset of q, and
has not been tested against a kdb+ installation.

## Quick start

```
cargo run --release --bin kix                      # q) prompt, in memory
cargo run --release --bin kix -- mydata            # durable workspace in ./mydata
cargo run --release --bin kix-serve -- mydata      # kdb+ IPC server on 127.0.0.1:5000 (--allow-shell: see below)
cargo run --release --bin kix -- --connect :5000   # shell attached to a server
cargo run --release --features gui --bin kix-gui   # desktop app
```

```q
q)trade: ([] time: 09:30:00 09:31:00 09:35:00; sym: `AAPL`MSFT`AAPL; price: 180 400 182.0; size: 100 200 300)
q)select vwap: size wavg price by sym from trade
q)quote: ([] time: 09:29:00 09:30:30; sym: `AAPL`MSFT; bid: 179.5 399.5)
q)aj[`sym`time; trade; quote]
```

The scripts of kdb+'s standard tick system (tickerplant, real-time and historical database)
[run unchanged](docs/ipc.md#tickerplant-systems), with logs in kixDB's own format.

Shell commands (`\ls`, `system "ls"`) run in a shell that serves no clients; a server runs them only with
`--allow-shell`, as [any client then can run programs](docs/ipc.md#shell-commands).

Functions run as [compiled code](docs/bytecode-design.md).

As a library:

```rust
let server = kixdb::Server::new();            // or Server::open("mydata")?
let mut conn = server.connect();
assert_eq!(conn.eval("sum 1 + til 10")?.to_string(), "55");
```

## A cluster

```
cargo build --release --workspace
kix-cluster --make-certs certs control shard0 shard1      # a certificate authority and one certificate per node
kix-shard --id 0 --listen 127.0.0.1:50051 --node-ca certs/ca.pem --node-cert certs/shard0.pem --node-key certs/shard0.key
kix-shard --id 1 --listen 127.0.0.1:50052 --node-ca certs/ca.pem --node-cert certs/shard1.pem --node-key certs/shard1.key
echo '{"shards":[{"id":0,"addr":"127.0.0.1:50051"},{"id":1,"addr":"127.0.0.1:50052"}]}' > cluster.json
kix-cluster --config cluster.json --state cluster.state --listen 5000 \
    --node-ca certs/ca.pem --node-cert certs/control.pem --node-key certs/control.key
kix --connect 127.0.0.1:5000
```

Tables are spread over the shards and queries give the answers one server would give. Shards can be
[added and removed](docs/distributed.md#changing-the-number-of-shards) while the cluster runs (and
[added by themselves](docs/distributed.md#adding-shards-by-itself) as memory calls for it), replicated with
Raft, and a write that spans shards is made [on all of them or none](docs/distributed.md#writes-that-span-shards). Read
[what the cluster does not guarantee](docs/distributed.md#limits) before relying on it. With
[several control nodes](docs/distributed.md#several-control-nodes), another takes over when the master stops. Nodes talk
over [mutual TLS](docs/distributed.md#security), unless started with
`--insecure`.

## Layout

| Path | Builds | Contents |
| --- | --- | --- |
| `src/` | `kixdb` (library), `kix`, `kix-serve` | engine, q / qSQL, joins, storage, IPC, shell, server |
| `src/gui/` | `kix-gui` (feature `gui`) | desktop app |
| `crates/parallel/raft` | `kix-raft` | Raft consensus core |
| `crates/parallel/shared-ces` | `kix-shared-ces` | cluster configuration, wire messages, Arrow conversion, routing, metrics |
| `crates/parallel/storage` | `kix-storage`, `kix-shard` | shard node |
| `crates/parallel/control` | `kix-control`, `kix-cluster` | control node and query planner |

`cargo build` and `cargo test` at the root cover the single-node package only; add `--workspace` for the cluster.

Building needs a C compiler (on Windows, the Visual Studio build tools) for the [mimalloc](https://crates.io/crates/mimalloc)
memory allocator, which the shell, the servers and the desktop app use because the engine runs markedly faster with it.
`--no-default-features` leaves it out of `kix`, `kix-serve` and `kix-gui`; the cluster's programs always use it.

## Documentation

* [Language](docs/language.md)
* [Storage](docs/storage.md)
* [IPC, TLS and shell commands](docs/ipc.md)
* [Shell and desktop app](docs/shell-and-gui.md)
* [Distributed edition](docs/distributed.md)
* [Benchmarks (TPC-H and TPC-DS)](docs/benchmarks.md)

## Testing and Benchmarks

```
cargo test --workspace --features gui
cargo run --release --example tpc                          # TPC-H + TPC-DS (default --sf 0.05)
cargo run --release -p kix-control --example tpch_cluster  # TPC-H on cluster vs single node (--sf 0.05)
cargo run --release -p kix-control --example tpcds_cluster # TPC-DS on cluster vs single node (--sf 0.05)
cargo run --release --bin kix -- examples/loops/run.q      # q that spends its time in loops and calls
```

The cluster tests start shard nodes in the test process and compare every answer with a single server, including a few
thousand generated queries and writes. Run together they need more open files than macOS allows by default, so on macOS
cargo starts tests (and `cargo run` programs) with the limit raised to 4,096
([.cargo/config.toml](.cargo/config.toml)). GitHub runs the tests on a Mac with Apple Silicon at each push and pull
request ([workflow](.github/workflows/macos.yml)).

## License

MIT

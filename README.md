# cokuyo

The Rust SDK of [Cokuyo](https://github.com/Cokuyo), a SCADA platform. It
follows, reads and writes the variables of a plant, gives their history, and
administers it.

```rust
use cokuyo::{Client, Login, News};

let plant = Client::connect("https://planta-norte", Login::service_token(token)).await?;
plant.write("/north/pump1/start", true).await?;

let mut line = plant.follow(["/north/line1/temperature"]).await?;
loop {
    match line.next().await? {
        News::Value { name, reading, is_current, .. } => {
            println!("{name}: {:?}, up to date: {is_current}", reading.value);
        }
        News::Lost { name, error, .. } => println!("{name} is no longer followed: {error}"),
    }
}
```

It runs on [Tokio](https://tokio.rs). Until version 1.0, anything may change.

## When the connection is lost

The SDK connects again by itself, first after about a second and then less often,
up to every 30 seconds.

- **What is followed** goes on. Meanwhile each value is marked as not current.
  `follow` then gives what each variable has now, and `follow_every` gives the
  changes that were missed, in order and only once.
- **A write without an answer** is sent again for 10 seconds, or for as long as
  the program says, up to 10 minutes. The server knows it by its number, so it is
  never done twice. After that it is `Error::WriteUnknown`: it may be done or not.
- **A write that the server refused** is never sent again by itself. After an
  order of 50 and another of 60, a late 50 would win.

To go on after a restart of the program, keep `FollowingEvery::last_seq` with your
own data and give it to `follow_every(...).after(seq)`. The SDK keeps nothing on
disk.

## Whom to trust

The SDK trusts the certificates that the operating system trusts. A server at a
plant often has its own:

```rust
// The authority of the plant.
let plant = Client::builder("planta-norte").trust_authorities(pem);
// Or the key of the server, whose fingerprint `cokuyo-server init` shows.
let plant = Client::builder("planta-norte").trust_key("3F:0A:...".parse()?);
```

## The history

```rust
// What each hour was like, since the first of December at the plant.
let speed = plant.history(["/north/pump1/speed"], "2026-12-01").every("1h").await?;

// The same as a file, for another program.
let mut file = plant.history(["/north/pump1/speed"], "2026-12-01")
    .download(HistoryFormat::Parquet).await?;
while let Some(part) = file.next().await? {
    disk.write_all(&part)?;
}
```

Without `every`, it gives what a chart needs: each value of the variables that have
few, and intervals of the others. `values` gives each one, in pages. When a download
is cut, it ends with an error, so a part of the file is never taken for the whole.

## The rest of the API

`Client::api` has the tree of variables, users, roles, service accounts,
integrations and settings. It is generated from the
[definitions of the protocol](https://github.com/Cokuyo/cokuyo-proto).

With the feature `json`, those messages can be written and read with serde, as the
JSON of the REST API.

## Examples

They read the address, the token and the fingerprint of the key from
`COKUYO_ADDRESS`, `COKUYO_TOKEN` and, if it is needed, `COKUYO_KEY`.

```sh
cargo run --example watch -- /north/line1/temperature
cargo run --example write -- /north/pump1/speed 1200
cargo run --example count -- /north/line1/boxes
```

## License

MIT; see [LICENSE](LICENSE). `proto/google` is of Google, under the Apache 2.0
license, and is only used to build.

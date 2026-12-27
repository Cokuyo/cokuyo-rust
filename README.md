# lirays

The Rust SDK of [LiRAYS Scada](https://github.com/LiRAYS-Automation), a SCADA platform. It
follows, reads and writes the variables of a plant, gives their history, and
administers it. It also connects a machine or a system of your own as a driver.

```rust
use lirays::{Client, Login, News};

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

## A driver of your own

A program that reads a machine or a system by itself registers as an **External
driver** in LiRAYS, which gives it a token. It uses only the variables in the table
of that driver.

```rust
use lirays::{CommandNews, Driver};

let oven = Driver::connect("https://planta-norte", token).await?;
oven.publish("/north/oven/temperature", 21.5).await?;

// What people and other programs write, to take it to the device.
let mut commands = oven.commands(["/north/oven/target"]).await?;
while let CommandNews::Command(command) = commands.next().await? {
    match heat_to(&command.value.data).await {
        Ok(()) => command.applied().await?,
        Err(why) => command.failed(why).await?,
    }
}
```

- While the program is away, its variables are marked as not trusted, and whoever
  writes one that it takes to the device is told at once.
- `publish_all` gives up to 10,000 values at once, which is the fast way.
- `set_quality` marks some variables when the device does not answer.
- `publish(...).late()` gives old values, which only go to the history.
- A driver has one program at a time. When another one connects with the same
  token, this one gets `Error::Replaced` and does not try again.

## When the connection is lost

The SDK connects again by itself, first after about a second and then less often,
up to every 30 seconds.

- **What is followed** goes on. Meanwhile each value is marked as not current.
  `follow` then gives what each variable has now, and `follow_every` gives the
  changes that were missed, in order and only once.
- **The alarms** go on too, and only what is different after the cut is told.
- **A write without an answer** is sent again for 10 seconds, or for as long as
  the program says, up to 10 minutes. The server knows it by its number, so it is
  never done twice. After that it is `Error::WriteUnknown`: it may be done or not.
- **A write that the server refused** is never sent again by itself. After an
  order of 50 and another of 60, a late 50 would win.
- **What a driver publishes** is numbered, and is sent again for 10 seconds or for
  as long as the program says. It is stored in order and never twice. Then the
  driver gives back the quality that its variables had, and takes its commands
  again.

To go on after a restart of the program, keep `FollowingEvery::last_seq` with your
own data and give it to `follow_every(...).after(seq)`. The SDK keeps nothing on
disk.

## Whom to trust

The SDK trusts the certificates that the operating system trusts. A server at a
plant often has its own:

```rust
// The authority of the plant.
let plant = Client::builder("planta-norte").trust_authorities(pem);
// Or the key of the server, whose fingerprint `lirays-server init` shows.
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

## What happened

```rust
let writes = plant.events().kinds(["write"]).about("/north").since("2026-12-01").await?;
for event in &writes {
    println!("{:?} wrote {:?} in {:?}", event.author.name, event.after, event.path);
}

let trail = plant.verify_events(EventJournal::Audit).await?;
```

The newest come first, 100 unless `limit` says another number. `pages` gives all of
them and `download` a file. The account gets only what it may read: writes, changes of
the configuration and logins need the permission `Audit`.

`verify_events` checks that nobody changed or took out an entry. Keep `trail.last`
somewhere outside the server and give it to `since` the next time: then not even
whoever can write on its disk can make up another trail.

## The alarms

```rust
let mut alarms = plant.follow_alarms("/north").at_least(AlarmPriority::High).await?;
loop {
    let news = alarms.next().await?;
    for alarm in &news.changed {
        println!("{:?}: {}", alarm.priority, alarm.message);
    }
    println!("{} need attention", alarms.list().len());
}
```

`next` gives the whole list the first time, and then what changes. `list` has all of
them, the most urgent first. Those that are shelved or out of service come only with
`with_hidden`.

```rust
plant.acknowledge([&alarm]).comment("On my way").await?;
plant.shelve([alarm.id], Duration::from_secs(3600), "Cleaning the sensor").await?;
```

An acknowledgement is of what the person saw: if the alarm became active again after
that, it is refused with `CONFLICT`. Each alarm has its own answer, and one that
somebody else acknowledged before is not an error. `unshelve`, `take_out_of_service`
and `put_back_in_service` do the rest.

## The rest of the API

`Client::api` has the tree of variables, users, roles, service accounts,
integrations, plant gateways and settings. It is generated from the
[definitions of the protocol](https://github.com/LiRAYS-Automation/lirays-proto).

With the feature `json`, those messages can be written and read with serde, as the
JSON of the REST API.

## Examples

They read the address, the token and the fingerprint of the key from
`LIRAYS_ADDRESS`, `LIRAYS_TOKEN` and, if it is needed, `LIRAYS_KEY`.

```sh
cargo run --example watch -- /north/line1/temperature
cargo run --example write -- /north/pump1/speed 1200
cargo run --example count -- /north/line1/boxes
cargo run --example alarms -- /north
```

`driver` is a simulated oven, whose token is that of an External driver with
`/north/oven/*` in its table:

```sh
cargo run --example driver -- /north/oven
```

## License

MIT; see [LICENSE](LICENSE). `proto/google` is of Google, under the Apache 2.0
license, and is only used to build.

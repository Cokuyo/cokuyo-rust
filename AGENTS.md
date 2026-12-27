# lirays-rust: instructions for agents

This repository holds the official Rust SDK of LiRAYS, the crate `lirays` on
crates.io. The `lirays` command is built on it. It is open source under the MIT
license.

## Layout

```
proto/               the definitions of the protocol: a submodule, pinned to a release
build/               writes the messages and the REST calls from them, at each build
src/client.rs        Client, and reading and writing
src/driver.rs        Driver, the program of an External driver
src/auth.rs          logging in, sessions and the store that several programs share
src/command_login.rs  logging in the `lirays` command from a browser
src/tls.rs           which servers are trusted
src/rest.rs          the request channel
src/api.rs           the generated calls of Client::api
src/history.rs       the past values, and their download
src/alarms.rs        the alarms that need attention, and what is done with them
src/live/            the live channel
  manager.rs         one task that keeps the connection and connects again
  socket.rs          one connection, from Hello to Goodbye
  latest.rs every.rs tree.rs alarms.rs commands.rs   what each kind of subscription does
                     with its news
  publisher.rs       what a driver publishes, by number
src/tests/           tests against a simulated server that cuts the connection
examples/            programs that connect to a real server
```

## Rules

- What the SDK promises is in the README, under "When the connection is lost".
  A change there needs a test that cuts the connection.
- A write that the server refused is never sent again. A write whose answer never
  came is never reported as done, or as not done.
- What a driver publishes keeps its order and its number. A number is not used
  again until every answer to the message that had it has arrived.
- A refresh token works only once. What uses one runs to its end, with the store
  locked, also when nobody waits for it.
- No `unwrap`, `expect` or `panic!` outside tests, and no silent errors.
- Tokens and passwords are never logged. A message with one has an empty `Debug`;
  a new secret field goes in `build/secrets.rs`.
- Generated code is never committed. Nothing is written by hand that the `.proto`
  files already say.
- Every public item has a doc comment. Other comments are few, for what is not
  obvious.
- The crate that is published includes the `.proto` files, so it builds without
  the submodule.
- Nothing here may depend on private LiRAYS code. Keep private details out of
  files, issues and pull requests: this repository is public. The tests against a
  real server are in the repository of the server.
- Write everything in English.

## Releasing

1. In a pull request, change the version in `Cargo.toml` and `Cargo.lock`, and add
   it to `CHANGELOG.md`.
2. Once it is merged, push the tag `v<version>` on that commit of `main`.
   `.github/workflows/publish.yml` checks it, tests it and publishes it on
   crates.io.

A version that is published cannot be changed or removed, only yanked.

## Checking locally

```sh
git submodule update --init
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
cargo deny check
cargo package --locked
```

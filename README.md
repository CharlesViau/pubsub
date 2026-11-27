# pubsub

A publish/subscribe relay for multiplayer games, over QUIC. Game clients
connect as players, game servers connect as services, and the relay carries
messages between them while telling the game servers who is who.

## Crates

Each crate depends only on the ones listed after it, so a change rebuilds that
crate and whatever sits above it, never the ones below.

| Crate | Folder | What it holds | Depends on |
|---|---|---|---|
| `protocol` | `communication/protocol` | Wire format: packets, framing, presence events, close codes | nothing |
| `transport` | `communication/transport` | TLS set-up and connection limits for QUIC | nothing |
| `communication` | `communication` | Connections, the client SDK, the server request loop | `protocol`, `transport` |
| `authentication` | `authentication` | Who a client is; the authentication port | nothing |
| `oidc` | `authentication/oidc` | OpenID Connect adapter (HTTP client, JWT checks) | `authentication` |
| `broker` | `relay/broker` | Routing rules: topics, subscriptions, mailboxes. No network | `authentication` |
| `relay` | `relay` | The QUIC server: joins `broker` and `communication` | `authentication`, `broker`, `communication` |
| `pubsub` | `.` | The server binary and its command line | all of the above |

CI checks these dependency rules on every push.

## Working on one crate

Build and test only what you are changing:

```text
cargo test -p protocol        # wire format
cargo test -p broker          # routing rules, no network involved
cargo test -p communication   # connections and the client SDK
cargo test -p relay           # the server
cargo test -p oidc            # token validation
cargo run -- --help           # the server binary
```

`cargo test --workspace` builds every test binary and is what CI runs.

Dependencies are built without debug information (see `[profile.dev.package."*"]`
in `Cargo.toml`), which keeps links fast and the `target` folder small. Your own
crates keep full debug information. If `target` grows to many gigabytes after
weeks of work, deleting it is safe.

## Demo

`cargo run -p demo` plays a narrated run in one terminal: two relays, a zone
server and three players. It is a separate crate that nothing depends on; see
`demo/README.md` to run it or remove it.

## Settings

Every setting of the server is an option of its command line, and each option
can also be given as an environment variable named after it: `--max-topics` is
read from `PUBSUB_MAX_TOPICS`. A `.env` file in the directory the server starts
from fills in the variables that are not set.

An option wins over a variable, a variable over the `.env` file, and the file
over the default.

`.env.example` lists every variable with what it does and its default. Copy it
to `.env` and uncomment the lines to change, or give it to Docker with
`--env-file`. It is generated from the command line and checked by the tests,
so it cannot fall out of date. `.env` itself is never committed.

Only the server binary reads the environment. The crates receive their settings
as values, and each default has one home: the crate that owns the setting, or
`src/cli/defaults.rs` for the few the server decides for itself. Protocol
values, such as close codes and the largest number of reliable lanes, are not
settings: client and relay must agree on them, so they are compiled into both.

## Several relays

Relays do not talk to each other. Each player connects to one relay; each game
server connects to all of them and uses them as one through `RelayGroup`
(`communication/src/relay_group`):

- what the game server publishes to a topic goes only to the relays where it
  subscribed players to that topic, and each of those relays delivers it to
  its own subscribers;
- what arrives is tagged with the relay it came from, because client
  identifiers are unique only within one relay: a player is named by a
  `ClientAddress` (relay + client);
- when a relay is lost the group says so and keeps working with the others;
- when the same account signs in on two relays, presence shows both sessions
  and the game server ends one with `disconnect_client`.

`tests/game_server_flow/several_relays.rs` shows all of this end to end.

## Measuring

```text
cargo bench --bench player_load -- --players 500   # one zone with authenticated players
cargo bench --bench quic_load -- --help            # raw publish/deliver load
cargo test --release --test game_server_flow measure -- --ignored --nocapture
```

`tests/game_server_flow.rs` shows, end to end, how a game server uses the relay.

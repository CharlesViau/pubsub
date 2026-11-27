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

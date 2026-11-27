# demo

A narrated run of the relay, for presentations. One terminal shows two relays,
a zone server and three players, and says in plain words what each one does.

```text
cargo run -p demo             # press Enter to move from one act to the next
cargo run -p demo -- --auto   # moves on by itself, slowly enough to read
cargo run -p demo -- --fast   # does not wait at all
```

Build it once before showing it (`cargo build -p demo`), so nobody waits for
the compiler.

Everything runs inside this one program, on local ports, with certificates made
for the run. Players are admitted on their name alone: a stand-in replaces the
identity provider.

## Removing it

Nothing depends on this crate. Delete this folder, then remove `"demo"` from
`members` in the root `Cargo.toml` and the `demo` lines from `.dockerignore`.

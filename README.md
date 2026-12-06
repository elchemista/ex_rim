# ExRIM

ExRIM is an Elixir implementation of the Relational Interaction Model. It manages episodes at stable relationship keys. A command addresses one specific episode, so a delayed confirmation or closure cannot affect a later episode at the same key.

Version 0.1.0 provides a pure transition function, configurable execution strategies, stores for volatile and durable state, and Elixir protocols for service rules and relationship addresses. The core has zero external dependencies. PostgreSQL integration uses a driver supplied by the host. The package requires Elixir 1.19 or later on a compatible Erlang/OTP release of at least 26.

## Get started

Run `iex -S mix` from the checkout.

```elixir
{:ok, store} = ExRIM.Store.ETS.start_link()
{:ok, table} = ExRIM.Store.ETS.table(store)
rim = ExRIM.new(store: {ExRIM.Store.ETS, table: table})
key = "example:relationship"

{:ok, %{phase: :pending, generation: 1}} = ExRIM.propose(rim, key, 1)
{:ok, %{phase: :idle, generation: 1}} = ExRIM.close(rim, key, 1)
{:ok, %{phase: :pending, generation: 2}} = ExRIM.propose(rim, key, 2)

{:error, :stale_episode} = ExRIM.confirm(rim, key, 1)
{:ok, %{phase: :pending, generation: 2}} = ExRIM.fetch(rim, key)
{:ok, %{phase: :active, generation: 2}} = ExRIM.confirm(rim, key, 2)
```

In an application, supervise the store once and share the runtime handle with the callers. ETS reads and updates to existing keys run in the calling process. ETS admits up to 100,000 distinct keys by default. Configure `:max_keys` for the working set of the service and use a durable adapter when keys or their replay history must outlive the table. [Storage guide](docs/storage.md)

## Integrate with OTP

Call the runtime directly from your own `GenServer` or tasks, or configure an execution strategy per service. Use one worker per active key for dedicated mailboxes or a fixed partition pool for a bounded worker count. Implement `ExRIM.Strategy` to plug in an application executor. [Choose or implement a strategy](docs/strategies.md)

You can also activate an actor explicitly through its pool.

```elixir
{:ok, _pool} =
  ExRIM.ActorSupervisor.start_link(name: Example.Relationships, runtime: rim)

{:ok, actor} = ExRIM.ActorSupervisor.actor(Example.Relationships, key)
{:ok, %{phase: :active, generation: 2}} = ExRIM.Actor.fetch(actor)
```

Each activated key gets a supervised `GenServer` registered under that key. The actor serializes commands in its mailbox and commits them through the same store boundary as the direct API. The store owns the slot. Stopping the actor releases the process and preserves the relationship state for the next activation. [Embedding and performance](docs/embedding.md) · [Service extension](docs/extending.md)

## Protocol

| Command | Successful transition |
| --- | --- |
| `propose(rim, key, episode)` | An idle slot becomes pending for its next generation. |
| `confirm(rim, key, episode)` | The matching pending episode becomes active. |
| `close(rim, key, episode)` | The matching pending or active episode becomes idle and retains its generation. |

`ExRIM.fetch/2` returns the slot at a key. An absent key returns an empty idle slot at generation and revision zero. Every successful transition increments the revision. Rejected domain commands leave the slot unchanged.

A generation identifies a particular episode. It can be published to participants once the proposal succeeds. A revision identifies a stored version and is used by the store to arbitrate concurrent writes. Use the same key and generation when retrying a previously addressed command. Applications supply caller identity and authorization separately.

Implement `ExRIM.Address` for service-specific key types. Implement `ExRIM.Protocol` to decide whether a service admits a command for the current slot and caller context. Each runtime can choose its own admission policy, execution strategy, and store. A custom store implements the `ExRIM.Store` behaviour. [Extending ExRIM](docs/extending.md)

## Develop

```sh
mix deps.get
mix format --check-formatted
mix test --warnings-as-errors
mix credo --strict
mix dialyzer
```

With the Lean specification checked out next to this repository and its toolchain available through Lake, run `mix run conformance/check.exs ../rim`. The comparison checks all 12 commands in each of the 49 state combinations of the two-key, two-episode reference model. For each of the 588 transitions, it compares command acceptance and the resulting phase and generation of both keys. The Elixir tests cover the storage and concurrency boundaries.

[Storage guide](docs/storage.md) · [Benchmarking and profiling](docs/performance.md) · [Changelog](CHANGELOG.md) · [Apache 2.0 license](LICENSE)

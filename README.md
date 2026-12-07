# ExRIM

[![CI](https://github.com/elchemista/ex_rim/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/elchemista/ex_rim/actions/workflows/ci.yml)
[![Version 0.1.0](https://img.shields.io/badge/version-0.1.0-blue)](CHANGELOG.md)
[![Elixir 1.19 and later](https://img.shields.io/badge/Elixir-1.19%2B-4B275F)](https://elixir-lang.org/)
[![Erlang/OTP 26 and later](https://img.shields.io/badge/OTP-26%2B-A90533)](https://www.erlang.org/)
[![License Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Lean 4 model](https://img.shields.io/badge/Lean%204-RIM%20model-2340a6)](https://github.com/elchemista/rim)

ExRIM is an Elixir library for managing relationships that can be **proposed, confirmed, and closed**. Use it for friendship requests, invitations, membership approvals, and similar workflows.

Suppose Alice withdraws her friendship request and sends Bob another one. If Bob accepts the first request late, the second should stay pending. ExRIM gives the relationship a stable key and each request its own generation. Every confirmation and closure names the generation it applies to.

Your application supplies the admission rules and chooses where to store the state. ExRIM checks the transition and commits it atomically at the relationship key. After commit, your code can update a read model, publish an event, or do both.

ExRIM implements the Relational Interaction Model as a pure transition function and a configurable runtime. The core has zero external dependencies. PostgreSQL and Phoenix PubSub integrations use dependencies supplied by the host. The package requires Elixir 1.19 or later on a compatible Erlang/OTP release of at least 26. [RIM specification and proofs in Lean 4](https://github.com/elchemista/rim)

## Run a complete example

Save this block as `friendship.exs` and run `elixir friendship.exs` from the checkout root. The script starts ETS and Phoenix PubSub, confirms the current request, updates an application projection with an anonymous function, and receives the committed event.

```elixir
Mix.install([
  {:ex_rim, path: File.cwd!()},
  {:phoenix_pubsub, "~> 2.2"}
])

defmodule Example.FailureHandler do
  @moduledoc "Reports relationship failures while preserving the original result."

  @behaviour ExRIM.FailureHandler

  @doc "Prints the stage at which a command or effect failed."
  @spec handle_failure(ExRIM.Failure.t(), keyword()) :: :propagate
  @impl ExRIM.FailureHandler
  def handle_failure(failure, _options) do
    IO.puts("Failure stage: #{failure.stage}")
    :propagate
  end
end

{:ok, _supervisor} =
  Supervisor.start_link(
    [
      {Phoenix.PubSub, name: Example.PubSub},
      {ExRIM.Store.ETS, name: Example.RelationshipStore}
    ],
    strategy: :one_for_one
  )

topic = "relationships:friendship"

rim =
  ExRIM.new(
    store: {:ets, Example.RelationshipStore},
    pubsub: {Example.PubSub, topic},
    failure_handler: Example.FailureHandler
  )

:ok = Phoenix.PubSub.subscribe(Example.PubSub, topic)
{:ok, projection} = Agent.start_link(fn -> %{} end)

key = "friendship/1-2"
participants = {1, 2}

{:ok, _} = ExRIM.propose(rim, key, 1, nil, publish: false)
{:ok, _} = ExRIM.close(rim, key, 1, nil, publish: false)
{:ok, _} = ExRIM.propose(rim, key, 2, nil, publish: false)

{:error, :stale_episode} = ExRIM.confirm(rim, key, 1)
{:ok, %{phase: :pending, generation: 2}} = ExRIM.fetch(rim, key)

{:ok, %{phase: :active, generation: 2} = slot} =
  ExRIM.confirm(rim, key, 2, %{actor: 2},
    on_commit: fn event ->
      row = %{participants: participants, episode: event.episode}
      Agent.update(projection, &Map.put(&1, event.key, row))
    end
  )

%{participants: ^participants, episode: 2} =
  Agent.get(projection, &Map.fetch!(&1, key))

receive do
  {:ex_rim, %{action: :confirm, key: ^key, slot: ^slot}} ->
    IO.puts("Friendship confirmed and published at revision #{slot.revision}")
after
  1_000 -> raise "Timed out waiting for the confirmation event"
end
```

`ExRIM.new/1` resolves the running ETS owner to its table once and configures the Phoenix publisher from the server and topic. The application supervises both children, subscribes from the receiver, and owns its projection. You can also configure each adapter explicitly. [Configure adapters explicitly](docs/effects.md#configure-adapters-explicitly)

The fourth argument is the caller context. This demo uses open admission. A friendship service can supply a policy that checks which participant may confirm. The final options work with `propose`, `confirm`, and `close`. The `fn` receives the committed event and captures the participants from the application. [Service admission policies](docs/extending.md)

In an application, supervise the store once and share the runtime handle with the callers. ETS reads and updates to existing keys run in the calling process. ETS admits up to 100,000 distinct keys by default. Configure `:max_keys` for the working set of the service and use a durable adapter when keys or their replay history must outlive the table. [Storage guide](docs/storage.md)

## Choose what happens after commit

| What the service needs | Configuration |
| --- | --- |
| Commit a transition on its own | Configure only the store and call `ExRIM.confirm/3`. |
| Run an anonymous function | Pass `on_commit: fn event -> ... end` on the command. |
| Publish committed events | Configure `:pubsub` for Phoenix PubSub or `:publisher` for a custom adapter. |
| Run both | Configure event publication and pass `:on_commit` on the command. |
| Suppress a single broadcast | Pass `publish: false` on that command. |

To see the short form, append this to the script. It uses a runtime with only a store.

```elixir
plain_rim = ExRIM.new(store: {:ets, Example.RelationshipStore})
plain_key = "friendship/3-4"

{:ok, _pending} = ExRIM.propose(plain_rim, plain_key, 1)
{:ok, %{phase: :active}} = ExRIM.confirm(plain_rim, plain_key, 1)
```

Calling `ExRIM.confirm/3` on a runtime with a publisher also broadcasts the event. The anonymous function is optional in either case.

Subscribers receive `{:ex_rim, event}`. If a callback or publisher fails after storage succeeds, the default result is `{:committed, slot, failures}`. Configure a failure handler to decide how your service reports or handles that outcome. [Runnable examples and failure handling](docs/effects.md)

## Integrate with OTP

Call the runtime directly from your own `GenServer` or tasks, or configure an execution strategy per service. Use one worker per active key for dedicated mailboxes or a fixed partition pool for a bounded worker count. Implement `ExRIM.Strategy` to plug in an application executor. [Choose or implement a strategy](docs/strategies.md)

To activate an actor through its pool, append these lines to the example script.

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

With the Lean specification checked out next to this repository and its toolchain available through Lake, run `mix run conformance/check.exs ../rim`. The comparison checks all 12 commands in each of the 49 state combinations of the two-key, two-episode reference model. For each of the 588 transitions, it compares command acceptance and the resulting phase and generation of both keys. The Elixir tests cover the storage and concurrency boundaries. [Lean reference repository](https://github.com/elchemista/rim)

[Storage guide](docs/storage.md) · [Benchmarking and profiling](docs/performance.md) · [Changelog](CHANGELOG.md) · [Apache 2.0 license](LICENSE)

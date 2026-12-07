# Post-commit effects

Every proposal, confirmation, or closure can run an application callback, publish an event, or do both. The runtime starts delivery after the store acknowledges the transition. The same API works with any implementation of `ExRIM.Store` and with direct, actor, and partitioned execution.

## Start a runtime with Phoenix PubSub

Run this example in a host application that includes `:phoenix_pubsub`. Start the two children below under your application's supervisor and subscribe from the process that will receive the events.

```elixir
{:ok, _supervisor} =
  Supervisor.start_link(
    [
      {Phoenix.PubSub, name: MyApp.PubSub},
      {ExRIM.Store.ETS, name: MyApp.RelationshipStore}
    ],
    strategy: :one_for_one
  )

topic = "relationships:friendship"

runtime =
  ExRIM.new(
    store: {:ets, MyApp.RelationshipStore},
    pubsub: {MyApp.PubSub, topic}
  )

:ok = Phoenix.PubSub.subscribe(MyApp.PubSub, topic)
```

Subscribers receive `{:ex_rim, %ExRIM.Event{}}`. The event contains the canonical relationship key, the action, the episode, and the committed slot. The callback can capture additional application data. The event excludes the caller context. [Phoenix PubSub](https://phoenix-pubsub.hexdocs.pm/Phoenix.PubSub.html#broadcast/3)

This example uses the Open admission policy. In a friendship service, configure a policy that checks the actor is the request recipient before confirming. [Service admission policies](extending.md)

## Select effects per command

The proposal publishes the event by using the runtime's publisher. The confirmation runs the inline callback and publishes the event. The closure runs its callback with publication disabled.

```elixir
key = "friendship:alice:bob"
caller = self()

receive_event = fn action ->
  receive do
    {:ex_rim, %ExRIM.Event{action: ^action, key: ^key} = event} -> event
  after
    1_000 -> raise "Timed out waiting for #{action}"
  end
end

{:ok, pending} = ExRIM.propose(runtime, key, 1)
%ExRIM.Event{episode: 1, slot: ^pending} = receive_event.(:propose)

{:ok, active} =
  ExRIM.confirm(runtime, key, 1, %{actor: "bob"},
    on_commit: fn event -> send(caller, {:confirmed, ExRIM.Event.id(event)}) end
  )

receive do
  {:confirmed, {^key, 2}} -> :ok
after
  1_000 -> raise "Confirmation callback was not called"
end

%ExRIM.Event{episode: 1, slot: ^active} = receive_event.(:confirm)

{:ok, closed} =
  ExRIM.close(runtime, key, 1, nil,
    publish: false,
    on_commit: fn event -> send(caller, {:closed, event.slot}) end
  )

receive do
  {:closed, ^closed} -> :ok
after
  1_000 -> raise "Closure callback was not called"
end
```

Leave the publisher unset when callbacks handle all delivery. With no caller context, pass `nil` in the context position. The actor command helpers accept the same final options argument. To connect another event system, implement `ExRIM.Publisher.publish/2`.

In an Ecto application, the callback can capture both user IDs and return the result of `Repo.insert/2` directly. This example assumes a pending friendship and a unique constraint on `(relationship_key, episode)`. A retry of the same projection then succeeds without inserting a second row.

```elixir
ExRIM.confirm(runtime, relationship_key, episode, %{actor: recipient_id},
  on_commit: fn event ->
    MyApp.Repo.insert(
      %MyApp.Friendship{
        requester_id: requester_id,
        recipient_id: recipient_id,
        relationship_key: event.key,
        episode: event.episode
      },
      on_conflict: :nothing,
      conflict_target: [:relationship_key, :episode]
    )
  end
)
```

The callback runs first, followed by publication. Both are attempted when configured. An exception or an error from one effect is reported independently of the other. The event reports the committed slot. A subscriber that builds a projection can use the revision to identify duplicate or older events. `ExRIM.Event.id/1` identifies an event within its store namespace.

## Handle failed effects and command errors

The default results distinguish three cases.

| Result | Meaning |
| --- | --- |
| `{:ok, slot}` | The store acknowledged the transition and the configured effects succeeded. |
| `{:error, reason}` | The command failed or its commit outcome is uncertain. An uncertain outcome carries `{:commit_unknown, reason}`. |
| `{:committed, slot, failures}` | The store acknowledged the transition and at least one effect failed. Failures are keyed by `:on_commit` or `:publish`. |

A callback error can occur after the confirmation commits.

```elixir
recovery_key = "friendship:alice:charlie"
{:ok, _pending} = ExRIM.propose(runtime, recovery_key, 1, nil, publish: false)

{:committed, %ExRIM.Slot{phase: :active}, [on_commit: :projection_unavailable]} =
  ExRIM.confirm(runtime, recovery_key, 1, %{actor: "charlie"},
    publish: false,
    on_commit: fn _event -> {:error, :projection_unavailable} end
  )
```

A custom `ExRIM.FailureHandler` can match the failure stage and recover a failed effect.

```elixir
defmodule MyApp.RelationshipFailures do
  @moduledoc "Schedules recovery for failed relationship effects."

  @behaviour ExRIM.FailureHandler

  @doc "Acknowledges a delivery failure once recovery is enqueued."
  @spec handle_failure(ExRIM.Failure.t(), keyword()) :: ExRIM.FailureHandler.decision()
  @impl ExRIM.FailureHandler
  def handle_failure(%{stage: :post_commit, event: event, reason: failed}, opts) do
    enqueue = Keyword.fetch!(opts, :enqueue)

    case enqueue.(event, failed) do
      :ok -> :handled
      {:error, reason} -> {:propagate, reason}
    end
  end

  def handle_failure(%ExRIM.Failure{}, _opts), do: :propagate
end

runtime =
  ExRIM.new(
    store: {:ets, MyApp.RelationshipStore},
    pubsub: {MyApp.PubSub, topic},
    failure_handler: {MyApp.RelationshipFailures, enqueue: &MyApp.Recovery.enqueue/2}
  )
```

`MyApp.Recovery.enqueue/2` belongs to the host application. A handler configured by module name receives an empty option list. Returning `:handled` acknowledges delivery failures only after a confirmed commit. Returning `{:propagate, reason}` can translate a command error or add a reason to a delivery failure. An uncertain commit retains its uncertainty marker.

The callback, publisher, and failure handler run in the API caller. A store conflict can retry the transition before commit. This retry runs neither effect. Delivery errors can require retrying the affected effect using the event, once its outcome has been reconciled.

Delivery is best-effort after the acknowledged commit. The caller can stop between storage and delivery. A service that requires recovery across that gap can enqueue a durable event inside the store's atomic write and use a separate delivery worker.

## Configure adapters explicitly

Pass the store and publisher modules with their options when you need direct control over each adapter. This example uses the same supervised processes as the setup above.

```elixir
{:ok, table} = ExRIM.Store.ETS.table(MyApp.RelationshipStore)

runtime =
  ExRIM.new(
    store: {ExRIM.Store.ETS, table: table},
    publisher: {ExRIM.Publisher.PhoenixPubSub, server: MyApp.PubSub, topic: topic}
  )
```

Choose either `pubsub: {server, topic}` or `publisher: {module, options}` for a runtime. Setting both to non-`nil` values raises `ArgumentError`. The ETS owner must be running when you request its table, either through `ExRIM.Store.ETS.table/1` or through `store: {:ets, owner}`.

[Store contract](storage.md) · [Service admission policies](extending.md)

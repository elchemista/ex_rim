# Execution strategies

Configure each service with an execution strategy, an admission policy, and a store. The strategy schedules a command. The policy decides whether the command may change the current slot. The store commits that change against the expected revision.

| Strategy | Execution | Use |
| --- | --- | --- |
| `ExRIM.Strategy.Direct` | Runs in the calling process. This is the default. | Direct calls from application workers and low-overhead access to ETS or a database pool. |
| `ExRIM.Strategy.Actor` | Activates a worker per key under `ExRIM.ActorSupervisor`. | A service that needs a mailbox and an explicit actor lifecycle for each active key. |
| `ExRIM.Strategy.Partitioned` | Routes by key to a fixed number of workers under `ExRIM.PartitionPool`. | A service that wants mailbox serialization and a fixed number of workers for many keys. |

Commands on two keys can share a partition and wait behind one another. The partition count bounds the number of workers. Set application-level concurrency limits for workloads that can accumulate requests faster than the workers process them. Reads through `ExRIM.fetch/2` go directly to the store.

## Configure a service

This example gives a service eight execution partitions and uses the ETS store. Start the owner and the pool under the application supervision tree.

```elixir
{:ok, owner} = ExRIM.Store.ETS.start_link()
{:ok, table} = ExRIM.Store.ETS.table(owner)

runtime =
  ExRIM.new(
    store: {ExRIM.Store.ETS, table: table},
    strategy: %ExRIM.Strategy.Partitioned{pool: Example.Relationships}
  )

{:ok, _pool} =
  ExRIM.PartitionPool.start_link(
    name: Example.Relationships,
    runtime: runtime,
    partitions: 8
  )

{:ok, %{phase: :pending}} = ExRIM.propose(runtime, "relationship/a-b", 1)
```

For the actor strategy, choose `%ExRIM.Strategy.Actor{pool: Example.Relationships}` and start `ExRIM.ActorSupervisor` with that name and runtime. A pool only accepts commands for the runtime it was configured with. This preserves the admission policy and store when several services run together.

## Implement a strategy

Implement `ExRIM.Strategy.dispatch/2` for your service's configuration. It receives an `ExRIM.Execution` carrying the original runtime, command, and caller context. Run it in the chosen process with `ExRIM.Execution.run/1` or delegate it to another strategy.

This strategy gives keys in a chosen namespace an actor and runs all other keys in the caller.

```elixir
defmodule Example.SelectiveExecution do
  @enforce_keys [:prefix, :actor_pool]
  defstruct [:prefix, :actor_pool]
end

defimpl ExRIM.Strategy, for: Example.SelectiveExecution do
  def dispatch(strategy, request) do
    if String.starts_with?(request.command.key, strategy.prefix) do
      ExRIM.Strategy.dispatch(%ExRIM.Strategy.Actor{pool: strategy.actor_pool}, request)
    else
      ExRIM.Execution.run(request)
    end
  end
end
```

Pass `%Example.SelectiveExecution{prefix: "scheduled/", actor_pool: Example.Relationships}` as `:strategy` and start the actor supervisor with that runtime. Other implementations can use workers the application already supervises.

Keep the original request intact and return its result. Choose the same route for a key when the service relies on a single mailbox for ordering. If a worker is lost after it may have committed, report the uncertain outcome and reconcile it from the store before issuing further commands. The runtime retries revision conflicts inside execution and reevaluates the admission policy against the refreshed slot.

[Store contract and durability](storage.md) · [Service admission policies](extending.md) · [OTP partition supervisor](https://elixir.hexdocs.pm/PartitionSupervisor.html)

# Embed ExRIM in an OTP application

One application process can handle commands for many relationships. Give an existing agent or session process an ExRIM runtime for its service. Call that runtime from its callbacks. Other application processes can use the same runtime and store concurrently.

```elixir
defmodule Example.Agent do
  use GenServer

  def start_link({runtime, agent_id}) do
    GenServer.start_link(__MODULE__, {runtime, agent_id})
  end

  def confirm(agent, address, episode) do
    GenServer.call(agent, {:confirm_relationship, address, episode})
  end

  @impl GenServer
  def init(state), do: {:ok, state}

  @impl GenServer
  def handle_call({:confirm_relationship, address, episode}, _from, {runtime, agent_id} = state) do
    context = %{actor: agent_id}
    reply = ExRIM.confirm(runtime, address, episode, context)
    {:reply, reply, state}
  end
end
```

The host authenticates the identity it uses to start a worker and decides which messages that worker may receive. The runtime validates the episode, calls the configured service policy, and commits against the expected revision. If two workers race on one relationship, a single revision can win. The other worker reloads the slot before retrying.

When a single process owns both an episode and related application state, the pure `ExRIM.Transition.apply/2` also fits inside a callback. In this form the host supplies admission rules and commits the resulting slot together with its own state. Use the store-backed runtime when different processes need access to the same slot.

## Choose the ownership boundary

- **Independent relationship commands.** Share an ETS runtime on one node when the service has a bounded set of keys. Callers read and update existing keys directly. A busy relationship can still contend on its revision.
- **Autonomous work for one relationship.** An application worker can own a timer, a conversation, or a workflow for that relationship. Use the optional ExRIM actor pool when a per-key mailbox is sufficient. Scale workers with the work that needs them.
- **Persistent or multi-node state.** Use a durable adapter and enforce a single atomic compare-and-swap per key. A local DETS file provides one durable owner. A multi-node deployment needs shared storage with transactional compare-and-swap or a durable owner per partition.
- **Cross-key queries and constraints.** Keep relationship listings, feeds, and search indexes as application projections. Put constraints such as shared quotas at a transaction boundary that covers the state involved.

Each key stores its current slot, including its last generation after closure. Set ETS capacity for all distinct keys expected during that table's lifetime. For a persistent service with steady churn of new keys, use a durable store and apply the service's retention policy only after obsolete references have been fenced.

## Measure the runtime

```sh
MIX_ENV=prod mix run bench/stores.exs 16 2000
```

The benchmark runs proposal, confirmation, and closure on one distinct key per caller. It reports the median of three local runs for direct execution with Memory and for all three built-in execution strategies with ETS. Pool and actor startup occur before timing. Use the benchmark with the scheduler count and workload that match the deployment. Hot keys, slow policies, and durable writes can have different costs.

[Store contract](storage.md) · [Custom service rules](extending.md)

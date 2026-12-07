# Extend ExRIM

ExRIM provides separate extension points for addressing, admission, execution, persistence, and delivery. An address implementation gives a service type a stable key. A protocol implementation decides whether the service accepts a command. A store implements atomic persistence. Services can share a store by using separate key namespaces. [Execution strategies](strategies.md) · [Post-commit effects](effects.md)

## Define a relationship address

`ExRIM.Address` resolves a value to a nonempty binary key. Binaries work directly. A service can give its own address type a stable encoding.

```elixir
defmodule Example.Membership do
  @enforce_keys [:group, :member]
  defstruct [:group, :member]
end

defimpl ExRIM.Address, for: Example.Membership do
  def key(%{group: group, member: member})
      when is_integer(group) and group > 0 and is_integer(member) and member > 0 do
    {:ok, "membership/#{group}/#{member}"}
  end

  def key(_address), do: {:error, :invalid_key}
end
```

Use the address with `ExRIM.fetch/2`, the three command helpers, or `ExRIM.ActorSupervisor.actor/2`. Commands constructed directly as `%ExRIM.Command{}` carry the resolved key.

## Define a service protocol

Implement `ExRIM.Protocol.admit/4` on a service configuration struct. It receives the command, current slot, and caller context. The callback runs for commands that pass the pure lifecycle rules. It returns `:ok` to admit the transition or `{:error, reason}` to reject it.

```elixir
defmodule Example.MembershipPolicy do
  @enforce_keys [:reviewer]
  defstruct [:reviewer]
end

defimpl ExRIM.Protocol, for: Example.MembershipPolicy do
  def admit(%{reviewer: reviewer}, %{action: :confirm}, _slot, %{actor: reviewer}), do: :ok

  def admit(_policy, %{action: :confirm}, _slot, _context),
    do: {:error, :reviewer_required}

  def admit(_policy, _command, _slot, _context), do: :ok
end
```

Compose the store, address, and policy together.

```elixir
{:ok, store} = ExRIM.Store.Memory.start_link()

runtime =
  ExRIM.new(
    store: {ExRIM.Store.Memory, server: store},
    protocol: %Example.MembershipPolicy{reviewer: 23}
  )

address = %Example.Membership{group: 12, member: 44}

{:ok, %{phase: :pending}} = ExRIM.propose(runtime, address, 1)

{:error, {:protocol_rejected, :reviewer_required}} =
  ExRIM.confirm(runtime, address, 1, %{actor: 99})

{:ok, %{phase: :active}} = ExRIM.confirm(runtime, address, 1, %{actor: 23})
```

The application supplies authenticated context and routes commands for each key through its service's configured runtime. The default policy admits all transitions allowed by the core. A service policy can impose additional rules. The pure transition determines how proposal, confirmation, and closure change the slot. Apply read access rules in the application before exposing results from `fetch`.

Keep the callback deterministic and free of side effects. A compare-and-swap conflict can cause reevaluation with a newer slot. Coordinate decisions that depend on other keys or shared resources at the application's transaction boundary.

## Activate and stop actors

Start `{ExRIM.ActorSupervisor, name: Example.Relationships, runtime: runtime}` in a supervision tree. It starts a unique registry and a dynamic supervisor for that pool. Activate actors with `ExRIM.ActorSupervisor.actor/2`. Each active key has one registered process in the pool. Activations return a registry reference rather than a PID.

`ExRIM.Actor.propose/3`, `confirm/3`, and `close/3` accept the caller context supported by the direct API. The actor carries its runtime handle and key. The store remains responsible for coordinating writes between actor pools and direct callers.

Use `ExRIM.Actor.stop/1` to passivate an actor. A later call to `ExRIM.ActorSupervisor.actor/2` activates a process for the same key and continues from its stored slot. Use separate pools for separate configurations or services. [Registry](https://elixir.hexdocs.pm/Registry.html) · [DynamicSupervisor](https://elixir.hexdocs.pm/DynamicSupervisor.html)

[Store contract](storage.md)

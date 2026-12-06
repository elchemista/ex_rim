defmodule ExRIM.ActorsTest do
  @moduledoc "Checks actor activation, passivation, address resolution, and admission."

  use ExUnit.Case, async: true

  alias ExRIM.{Actor, ActorSupervisor, Command, Slot}
  alias ExRIM.Store.Memory

  @key "connection/a-b"
  @other_key "connection/b-c"
  @pool __MODULE__

  defmodule NamedAddress do
    @moduledoc "A test address with a namespace and a local name."

    @enforce_keys [:namespace, :name]
    defstruct [:namespace, :name]
  end

  defimpl ExRIM.Address, for: NamedAddress do
    @moduledoc "Encodes a test address as a namespaced relationship key."

    @impl true
    def key(%NamedAddress{namespace: namespace, name: name}) do
      {:ok, namespace <> "/" <> name}
    end
  end

  defmodule ApprovalPolicy do
    @moduledoc "Test policy configuration that names the approver for confirmation."

    @enforce_keys [:approver]
    defstruct [:approver]
  end

  defimpl ExRIM.Protocol, for: ApprovalPolicy do
    @moduledoc "Requires the configured approver for confirmation."

    @impl true
    def admit(%ApprovalPolicy{approver: approver}, %Command{action: :confirm}, _slot, context) do
      case context do
        %{actor: ^approver} -> :ok
        _ -> {:error, :approver_required}
      end
    end

    def admit(_policy, _command, _slot, _context), do: :ok
  end

  setup do
    store = start_supervised!({Memory, []})
    runtime = ExRIM.new(store: {Memory, server: store})
    start_supervised!({ActorSupervisor, name: @pool, runtime: runtime})
    %{runtime: runtime, store: store}
  end

  test "concurrent activation gives every caller the same actor" do
    activations =
      1..32
      |> Task.async_stream(
        fn _ ->
          {:ok, actor} = ActorSupervisor.actor(@pool, @key)
          {actor, GenServer.whereis(actor)}
        end,
        max_concurrency: 32,
        ordered: false
      )
      |> Enum.map(fn {:ok, activation} -> activation end)

    assert [{actor, pid}] = Enum.uniq(activations)
    assert is_pid(pid)
    assert {:ok, %Slot{phase: :idle, revision: 0}} = Actor.fetch(actor)
  end

  test "passivation keeps retired identity and allows a new actor to recover the slot" do
    assert {:ok, actor} = ActorSupervisor.actor(@pool, @key)
    original_pid = GenServer.whereis(actor)
    monitor = Process.monitor(original_pid)

    assert {:ok, %Slot{phase: :pending, generation: 1}} = Actor.propose(actor, 1)

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: 2} = retired} =
             Actor.close(actor, 1)

    assert :ok = Actor.stop(actor)
    assert_receive {:DOWN, ^monitor, :process, ^original_pid, :normal}, 1_000
    assert {:ok, ^actor} = ActorSupervisor.actor(@pool, @key)
    replacement_pid = GenServer.whereis(actor)
    assert is_pid(replacement_pid) and replacement_pid != original_pid
    assert {:ok, ^retired} = Actor.fetch(actor)

    assert {:ok, %Slot{phase: :pending, generation: 2, revision: 3} = pending} =
             Actor.propose(actor, 2)

    assert {:error, :stale_episode} = Actor.confirm(actor, 1)
    assert {:ok, ^pending} = Actor.fetch(actor)
  end

  test "different keys have separate actors and slots" do
    assert {:ok, first} = ActorSupervisor.actor(@pool, @key)
    assert {:ok, second} = ActorSupervisor.actor(@pool, @other_key)
    assert GenServer.whereis(first) != GenServer.whereis(second)

    assert {:ok, %Slot{phase: :pending, generation: 1}} = Actor.propose(first, 1)
    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} = Actor.fetch(second)
  end

  test "a custom address resolves to the same slot in the direct and actor APIs", %{
    runtime: runtime
  } do
    address = %NamedAddress{namespace: "connection", name: "a-b"}

    assert {:ok, %Slot{phase: :pending, generation: 1} = proposed} =
             ExRIM.propose(runtime, address, 1)

    assert {:ok, actor} = ActorSupervisor.actor(@pool, address)
    assert {:ok, ^actor} = ActorSupervisor.actor(@pool, @key)
    assert {:ok, ^proposed} = Actor.fetch(actor)

    assert {:ok, %Slot{phase: :active, generation: 1} = active} = Actor.confirm(actor, 1)
    assert {:ok, ^active} = ExRIM.fetch(runtime, address)
  end

  test "an actor passes context to the runtime's protocol before committing", %{store: store} do
    runtime =
      ExRIM.new(
        store: {Memory, server: store},
        protocol: %ApprovalPolicy{approver: "reviewer"}
      )

    pool = ExRIM.ActorsTest.ApprovalPool
    start_supervised!({ActorSupervisor, name: pool, runtime: runtime}, id: :approval_pool)
    assert {:ok, actor} = ActorSupervisor.actor(pool, @key)

    assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1} = proposed} =
             Actor.propose(actor, 1)

    assert {:error, {:protocol_rejected, :approver_required}} =
             Actor.confirm(actor, 1, %{actor: "applicant"})

    assert {:ok, ^proposed} = Actor.fetch(actor)

    assert {:ok, %Slot{phase: :active, generation: 1, revision: 2}} =
             Actor.confirm(actor, 1, %{actor: "reviewer"})
  end
end

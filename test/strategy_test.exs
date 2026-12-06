defmodule ExRIM.StrategyTest do
  @moduledoc "Checks execution routing, service isolation, and admission across strategies."

  use ExUnit.Case, async: true

  alias ExRIM.{ActorSupervisor, Command, Execution, PartitionPool, Slot, Strategy}
  alias ExRIM.Store.ETS
  alias ExRIM.Strategy.{Actor, Direct, Partitioned}

  @actor_pool __MODULE__.ActorPool
  @partition_pool __MODULE__.PartitionPool
  @key "relationship/1"

  defmodule ReviewPolicy do
    @moduledoc "Test policy configuration that identifies the relationship reviewer."

    @enforce_keys [:reviewer]
    defstruct [:reviewer]
  end

  defimpl ExRIM.Protocol, for: ReviewPolicy do
    @moduledoc "Restricts confirmation to the reviewer in the caller context."

    @impl true
    def admit(%ReviewPolicy{reviewer: reviewer}, %Command{action: :confirm}, _slot, context) do
      case context do
        %{actor: ^reviewer} -> :ok
        _ -> {:error, :reviewer_required}
      end
    end

    def admit(_policy, _command, _slot, _context), do: :ok
  end

  defmodule ServiceStrategy do
    @moduledoc "Test execution configuration for requests that need review."

    @enforce_keys [:pool]
    defstruct [:pool]
  end

  defimpl ExRIM.Strategy, for: ServiceStrategy do
    @moduledoc "Routes reviewed keys to a partition pool and ordinary keys to the caller."

    @impl true
    def dispatch(%ServiceStrategy{pool: pool}, %Execution{command: %Command{key: key}} = request) do
      case key do
        "review/" <> _rest -> Strategy.dispatch(%Partitioned{pool: pool}, request)
        _key -> Execution.run(request)
      end
    end
  end

  setup do
    owner = start_supervised!(ETS)
    assert {:ok, table} = ETS.table(owner)
    %{store: {ETS, table: table}}
  end

  for strategy <- [%Direct{}, %Actor{pool: @actor_pool}, %Partitioned{pool: @partition_pool}] do
    test "#{inspect(strategy.__struct__)} keeps admission and episode semantics", %{store: store} do
      strategy = unquote(Macro.escape(strategy))
      policy = %ReviewPolicy{reviewer: "reviewer"}
      runtime = ExRIM.new(store: store, protocol: policy, strategy: strategy)
      start_executor(strategy, runtime)

      assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1} = proposed} =
               ExRIM.propose(runtime, @key, 1)

      assert {:error, {:protocol_rejected, :reviewer_required}} =
               ExRIM.confirm(runtime, @key, 1, %{actor: "applicant"})

      assert {:ok, ^proposed} = ExRIM.fetch(runtime, @key)

      assert {:ok, %Slot{phase: :active, generation: 1, revision: 2}} =
               ExRIM.confirm(runtime, @key, 1, %{actor: "reviewer"})

      assert {:ok, %Slot{phase: :idle, generation: 1, revision: 3}} =
               ExRIM.close(runtime, @key, 1)

      assert {:ok, %Slot{phase: :pending, generation: 2, revision: 4} = current} =
               ExRIM.propose(runtime, @key, 2)

      assert {:error, :stale_episode} = ExRIM.confirm(runtime, @key, 1, %{actor: "reviewer"})
      assert {:ok, ^current} = ExRIM.fetch(runtime, @key)
    end
  end

  test "a service strategy selects a fixed pool for one key namespace", %{store: store} do
    runtime = ExRIM.new(store: store, strategy: %ServiceStrategy{pool: @partition_pool})

    assert {:ok, %Slot{phase: :pending}} = ExRIM.propose(runtime, "ordinary/1", 1)
    assert {:error, :execution_unavailable} = ExRIM.propose(runtime, "review/1", 1)
    assert {:ok, %Slot{phase: :idle, revision: 0}} = ExRIM.fetch(runtime, "review/1")

    start_executor(%Partitioned{pool: @partition_pool}, runtime)
    assert %{active: 2} = PartitionSupervisor.count_children(@partition_pool)
    children = PartitionSupervisor.which_children(@partition_pool)

    for id <- 1..16 do
      assert {:ok, %Slot{phase: :pending, revision: 1}} =
               ExRIM.propose(runtime, "review/#{id}", 1)
    end

    assert MapSet.new(PartitionSupervisor.which_children(@partition_pool)) == MapSet.new(children)
  end

  for strategy <- [%Actor{pool: @actor_pool}, %Partitioned{pool: @partition_pool}] do
    test "#{inspect(strategy.__struct__)} guards the runtime configured in its pool", %{
      store: store
    } do
      strategy = unquote(Macro.escape(strategy))

      runtime =
        ExRIM.new(store: store, protocol: %ReviewPolicy{reviewer: "reviewer"}, strategy: strategy)

      other_runtime = ExRIM.new(store: store, strategy: strategy)
      start_executor(strategy, runtime)

      assert {:ok, %Slot{phase: :pending} = current} = ExRIM.propose(runtime, @key, 1)
      assert {:error, :runtime_mismatch} = ExRIM.confirm(other_runtime, @key, 1)
      assert {:ok, ^current} = ExRIM.fetch(runtime, @key)
    end
  end

  test "a missing actor pool leaves the slot untouched", %{store: store} do
    runtime = ExRIM.new(store: store, strategy: %Actor{pool: @actor_pool})
    assert {:error, :actor_pool_unavailable} = ExRIM.propose(runtime, @key, 1)
    assert {:ok, %Slot{phase: :idle, revision: 0}} = ExRIM.fetch(runtime, @key)
  end

  defp start_executor(%Direct{}, _runtime), do: :ok

  defp start_executor(%Actor{pool: pool}, runtime) do
    start_supervised!({ActorSupervisor, name: pool, runtime: runtime})
  end

  defp start_executor(%Partitioned{pool: pool}, runtime) do
    start_supervised!({PartitionPool, name: pool, runtime: runtime, partitions: 2})
  end
end

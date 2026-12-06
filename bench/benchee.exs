defmodule ExRIM.BencheeSuite do
  @moduledoc """
  Compares the cost of a pure episode lifecycle with the store and worker paths.

  Every runtime scenario updates one pre-existing key across samples.
  """

  alias ExRIM.{ActorSupervisor, Command, PartitionPool, Slot, Transition}
  alias ExRIM.Store.{ETS, Memory}
  alias ExRIM.Strategy.{Actor, Direct, Partitioned}

  @key "bench/relationship"

  @doc "Runs the lifecycle scenarios with the supplied Benchee options."
  @spec run(keyword()) :: Benchee.Suite.t()
  def run(options) do
    {:ok, supervisor} = DynamicSupervisor.start_link(strategy: :one_for_one)

    try do
      scenarios = %{
        "pure lifecycle" => &pure_lifecycle/0,
        "ETS / direct" => scenario(supervisor, ETS, %Direct{}),
        "ETS / actor" => scenario(supervisor, ETS, %Actor{pool: __MODULE__.Actors}),
        "ETS / partitioned" =>
          scenario(supervisor, ETS, %Partitioned{pool: __MODULE__.Partitions}),
        "Memory / direct" => scenario(supervisor, Memory, %Direct{})
      }

      IO.puts("""
      Each sample proposes, confirms, and closes one existing key.
      Store and pool startup, key creation, and generation lookup precede timing.
      Benchee measures allocations and reductions in the calling process.
      Use the growth profile for retained ETS memory and work in other BEAM processes.
      """)

      Benchee.run(scenarios, Keyword.put(options, :parallel, 1))
    after
      Supervisor.stop(supervisor)
    end
  end

  defp scenario(supervisor, adapter, strategy) do
    store = start_store(supervisor, adapter)
    runtime = ExRIM.new(store: store, strategy: strategy)
    start_pool(supervisor, strategy, runtime)

    {:ok, %Slot{phase: :pending}} = ExRIM.propose(runtime, @key, 1)
    {:ok, %Slot{phase: :idle}} = ExRIM.close(runtime, @key, 1)

    {fn episode -> lifecycle(runtime, episode) end,
     before_each: fn _input ->
       {:ok, %Slot{phase: :idle, generation: generation}} = ExRIM.fetch(runtime, @key)
       generation + 1
     end}
  end

  defp start_store(supervisor, ETS) do
    {:ok, owner} = DynamicSupervisor.start_child(supervisor, {ETS, max_keys: 1})
    {:ok, table} = ETS.table(owner)
    {ETS, table: table}
  end

  defp start_store(supervisor, Memory) do
    {:ok, owner} = DynamicSupervisor.start_child(supervisor, {Memory, []})
    {Memory, server: owner}
  end

  defp start_pool(_supervisor, %Direct{}, _runtime), do: :ok

  defp start_pool(supervisor, %Actor{pool: name}, runtime) do
    {:ok, _pool} =
      DynamicSupervisor.start_child(supervisor, {ActorSupervisor, name: name, runtime: runtime})
  end

  defp start_pool(supervisor, %Partitioned{pool: name}, runtime) do
    {:ok, _pool} =
      DynamicSupervisor.start_child(
        supervisor,
        {PartitionPool, name: name, runtime: runtime, partitions: 4}
      )
  end

  defp lifecycle(runtime, episode) do
    {:ok, %Slot{phase: :pending, generation: ^episode}} = ExRIM.propose(runtime, @key, episode)
    {:ok, %Slot{phase: :active, generation: ^episode}} = ExRIM.confirm(runtime, @key, episode)
    {:ok, %Slot{phase: :idle, generation: ^episode}} = ExRIM.close(runtime, @key, episode)
    :ok
  end

  defp pure_lifecycle do
    existing = %Slot{phase: :idle, generation: 1, revision: 2}
    proposal = %Command{action: :propose, key: @key, episode: 2}
    confirmation = %Command{proposal | action: :confirm}
    closure = %Command{proposal | action: :close}

    {:ok, %Slot{phase: :pending, generation: 2} = pending} = Transition.apply(existing, proposal)

    {:ok, %Slot{phase: :active, generation: 2} = active} = Transition.apply(pending, confirmation)

    {:ok, %Slot{phase: :idle, generation: 2}} = Transition.apply(active, closure)
    :ok
  end
end

case System.argv() do
  [] ->
    ExRIM.BencheeSuite.run(warmup: 1, time: 2, memory_time: 1, reduction_time: 1)

  ["--quick"] ->
    ExRIM.BencheeSuite.run(warmup: 0.1, time: 0.2, memory_time: 0.1, reduction_time: 0.1)

  _args ->
    raise ArgumentError, "usage: mix run bench/benchee.exs [--quick]"
end

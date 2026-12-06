defmodule ExRIM.StoreBench do
  @moduledoc "Measures concurrent relationship lifecycles across stores and execution strategies."

  alias ExRIM.{ActorSupervisor, PartitionPool}
  alias ExRIM.Store.{ETS, Memory}
  alias ExRIM.Strategy.{Actor, Direct, Partitioned}

  @doc "Reports median throughput for each strategy with the given caller and episode counts."
  @spec run(pos_integer(), pos_integer()) :: :ok
  def run(workers, episodes) do
    IO.puts(
      "#{workers} callers, #{episodes} episodes per caller, #{System.schedulers_online()} schedulers"
    )

    for mode <- [:memory, :ets, :ets_with_actors, :ets_partitioned] do
      samples =
        for _sample <- 1..3 do
          measure(mode, workers, episodes)
        end

      microseconds = samples |> Enum.sort() |> Enum.at(1)
      commands = workers * episodes * 3
      per_second = round(commands * 1_000_000 / microseconds)
      IO.puts("#{mode}\t#{per_second} commands/s\t#{Float.round(microseconds / 1_000, 1)} ms")
    end
  end

  defp measure(mode, worker_count, episodes) do
    {owner, store} = start_store(mode)
    strategy = strategy(mode)
    runtime = ExRIM.new(store: store, strategy: strategy)
    pool = start_pool(strategy, runtime, min(worker_count, System.schedulers_online()))

    try do
      callers =
        for index <- 1..worker_count do
          key = "bench/#{index}"
          prepare(strategy, key)

          Task.async(fn ->
            receive do
              :start ->
                Enum.each(1..episodes, fn episode ->
                  {:ok, _} = ExRIM.propose(runtime, key, episode)
                  {:ok, _} = ExRIM.confirm(runtime, key, episode)
                  {:ok, _} = ExRIM.close(runtime, key, episode)
                end)

                :ok
            end
          end)
        end

      {duration, _} =
        :timer.tc(fn ->
          Enum.each(callers, fn task -> send(task.pid, :start) end)
          Task.await_many(callers, :infinity)
        end)

      duration
    after
      if pool, do: Supervisor.stop(pool)
      GenServer.stop(owner)
    end
  end

  defp start_store(:memory) do
    {:ok, owner} = Memory.start_link()
    {owner, {Memory, server: owner}}
  end

  defp start_store(_mode) do
    {:ok, owner} = ETS.start_link()
    {:ok, table} = ETS.table(owner)
    {owner, {ETS, table: table}}
  end

  defp strategy(:ets_with_actors), do: %Actor{pool: ExRIM.BenchActors}
  defp strategy(:ets_partitioned), do: %Partitioned{pool: ExRIM.BenchPartitions}
  defp strategy(_mode), do: %Direct{}

  defp start_pool(%Actor{pool: name}, runtime, _partitions) do
    {:ok, pool} = ActorSupervisor.start_link(name: name, runtime: runtime)
    pool
  end

  defp start_pool(%Partitioned{pool: name}, runtime, partitions) do
    {:ok, pool} = PartitionPool.start_link(name: name, runtime: runtime, partitions: partitions)
    pool
  end

  defp start_pool(%Direct{}, _runtime, _partitions), do: nil

  defp prepare(%Actor{pool: name}, key) do
    {:ok, _actor} = ActorSupervisor.actor(name, key)
  end

  defp prepare(_strategy, _key), do: :ok
end

case System.argv() do
  [] ->
    ExRIM.StoreBench.run(System.schedulers_online(), 2_000)

  [workers, episodes] ->
    workers = String.to_integer(workers)
    episodes = String.to_integer(episodes)

    if workers < 1 or episodes < 1 do
      raise ArgumentError, "worker and episode counts must be positive"
    end

    ExRIM.StoreBench.run(workers, episodes)

  _args ->
    raise ArgumentError, "usage: mix run bench/stores.exs [WORKERS EPISODES]"
end

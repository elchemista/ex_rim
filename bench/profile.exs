defmodule ExRIM.Profile do
  @moduledoc """
  Profiles episode lifecycles in a standalone benchmark VM.

  Reuse reopens the same set of keys in every batch. Churn creates a new set
  per batch. Both runs keep the closed slots needed for replay protection.
  The workload reaches the configured ETS capacity in both cases.
  """

  alias ExRIM.{ActorSupervisor, PartitionPool}
  alias ExRIM.Store.ETS
  alias ExRIM.Strategy.{Actor, Direct, Partitioned}

  @columns ~w(strategy workload batch keys capacity commands elapsed_us vm_reductions
              store_bytes vm_ets_bytes vm_process_bytes vm_total_bytes vm_process_count)

  @doc "Runs both workloads with the requested strategy and writes CSV to standard output."
  @spec run(pos_integer(), pos_integer(), String.t()) :: :ok
  def run(batches, batch_size, strategy_name) do
    strategy = strategy(strategy_name)

    IO.puts(
      :stderr,
      "#{batches} batches of #{batch_size} lifecycles on #{System.schedulers_online()} schedulers. " <>
        "VM reduction deltas include worker and background activity. " <>
        "Memory columns are point-in-time snapshots."
    )

    IO.puts(Enum.join(@columns, ","))

    measure(:reuse, batch_size, batches, batch_size, strategy_name, strategy)
    measure(:churn, batches * batch_size, batches, batch_size, strategy_name, strategy)
  end

  defp measure(workload, capacity, batches, batch_size, strategy_name, strategy) do
    {:ok, owner} = ETS.start_link(max_keys: capacity)
    {:ok, table} = ETS.table(owner)

    try do
      runtime = ExRIM.new(store: {ETS, table: table}, strategy: strategy)
      pool = start_pool(strategy, runtime)

      try do
        report(strategy_name, workload, 0, owner, capacity, {0, 0, 0})

        for batch <- 1..batches do
          {keys, episode} = batch_input(workload, batch, batch_size)
          measurements = run_batch(runtime, keys, episode)
          report(strategy_name, workload, batch, owner, capacity, measurements)
        end

        {:ok, %{key_count: ^capacity}} = ETS.stats(owner)
        {:error, :capacity_exceeded} = ExRIM.propose(runtime, "profile/overflow", 1)
        {:error, :stale_episode} = ExRIM.confirm(runtime, "profile/1", 1)
      after
        if pool, do: Supervisor.stop(pool)
      end
    after
      GenServer.stop(owner)
    end

    :undefined = :ets.info(table)
    report(strategy_name, workload, "released", nil, capacity, {0, 0, 0})
  end

  defp batch_input(:reuse, batch, size), do: {1..size, batch}

  defp batch_input(:churn, batch, size) do
    {((batch - 1) * size + 1)..(batch * size), 1}
  end

  defp run_batch(runtime, keys, episode) do
    # Use the cumulative counter so calls by other code cannot reset the baseline.
    {before_reductions, _} = :erlang.statistics(:exact_reductions)
    started = System.monotonic_time(:microsecond)

    Enum.each(keys, fn index ->
      key = "profile/#{index}"
      {:ok, _slot} = ExRIM.propose(runtime, key, episode)
      {:ok, _slot} = ExRIM.confirm(runtime, key, episode)
      {:ok, _slot} = ExRIM.close(runtime, key, episode)
    end)

    elapsed = System.monotonic_time(:microsecond) - started
    {after_reductions, _} = :erlang.statistics(:exact_reductions)
    {Range.size(keys) * 3, elapsed, after_reductions - before_reductions}
  end

  defp report(strategy, workload, batch, owner, capacity, {commands, elapsed, reductions}) do
    {keys, store_bytes} = store_size(owner)
    memory = :erlang.memory()

    IO.puts(
      Enum.join(
        [
          strategy,
          workload,
          batch,
          keys,
          capacity,
          commands,
          elapsed,
          reductions,
          store_bytes,
          memory[:ets],
          memory[:processes],
          memory[:total],
          :erlang.system_info(:process_count)
        ],
        ","
      )
    )
  end

  defp store_size(nil), do: {0, 0}

  defp store_size(owner) do
    {:ok, %{key_count: keys, memory_bytes: bytes}} = ETS.stats(owner)
    {keys, bytes}
  end

  defp strategy("direct"), do: %Direct{}
  defp strategy("actor"), do: %Actor{pool: ExRIM.ProfileActors}
  defp strategy("partitioned"), do: %Partitioned{pool: ExRIM.ProfilePartitions}

  defp strategy(_name) do
    raise ArgumentError, "strategy must be direct, actor, or partitioned"
  end

  defp start_pool(%Direct{}, _runtime), do: nil

  defp start_pool(%Actor{pool: name}, runtime) do
    {:ok, pool} = ActorSupervisor.start_link(name: name, runtime: runtime)
    pool
  end

  defp start_pool(%Partitioned{pool: name}, runtime) do
    {:ok, pool} = PartitionPool.start_link(name: name, runtime: runtime)
    pool
  end
end

case System.argv() do
  [] ->
    ExRIM.Profile.run(8, 2_500, "direct")

  [batches, batch_size | strategy] when length(strategy) <= 1 ->
    batches = String.to_integer(batches)
    batch_size = String.to_integer(batch_size)

    if batches < 1 or batch_size < 1 do
      raise ArgumentError, "batch count and batch size must be positive"
    end

    ExRIM.Profile.run(batches, batch_size, List.first(strategy, "direct"))

  _args ->
    raise ArgumentError,
          "usage: mix run bench/profile.exs [BATCHES KEYS_PER_BATCH [direct|actor|partitioned]]"
end

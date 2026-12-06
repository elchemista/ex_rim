defmodule ExRIM.ETSStoreTest do
  @moduledoc "Checks atomic ETS updates, capacity, and supervised table lifetime."

  use ExUnit.Case, async: true

  alias ExRIM.{Command, Slot}
  alias ExRIM.Store.ETS

  @owner_name __MODULE__.Owner
  @key "connection/a-b"

  defmodule Client do
    @moduledoc "A caller-owned GenServer that executes relationship commands."

    use GenServer

    @doc "Starts a linked client using the given runtime."
    @spec start_link(ExRIM.t()) :: GenServer.on_start()
    def start_link(runtime), do: GenServer.start_link(__MODULE__, runtime)

    @impl true
    def init(runtime), do: {:ok, runtime}

    @impl true
    def handle_call(command, _from, runtime) do
      {:reply, ExRIM.execute(runtime, command), runtime}
    end
  end

  setup context do
    options = [name: @owner_name] ++ (Map.take(context, [:max_keys]) |> Map.to_list())
    owner = start_supervised!({ETS, options}, id: :ets_owner)
    assert {:ok, table} = ETS.table(owner)
    %{owner: owner, table: table, runtime: ExRIM.new(store: {ETS, table: table})}
  end

  test "uses uncompressed ETS by default and supports a compressed table", %{table: table} do
    assert :ets.info(table, :compressed) == false

    owner = start_supervised!({ETS, compressed: true}, id: :compressed_ets_owner)
    assert {:ok, compressed} = ETS.table(owner)
    assert :ets.info(compressed, :compressed) == true

    runtime = ExRIM.new(store: {ETS, table: compressed})
    assert {:ok, %Slot{phase: :pending, revision: 1}} = ExRIM.propose(runtime, @key, 1)
    assert {:ok, %Slot{phase: :active, revision: 2}} = ExRIM.confirm(runtime, @key, 1)
    assert {:ok, %Slot{phase: :idle, revision: 3}} = ExRIM.close(runtime, @key, 1)
    assert {:error, :stale_episode} = ExRIM.confirm(runtime, @key, 1)
  end

  test "concurrent lifecycles on independent keys retain their own generations", %{
    runtime: runtime
  } do
    keys = Enum.map(1..128, &"connection/#{&1}")

    results =
      concurrent(keys, fn key ->
        assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1}} =
                 ExRIM.propose(runtime, key, 1)

        assert {:ok, %Slot{phase: :active, generation: 1, revision: 2}} =
                 ExRIM.confirm(runtime, key, 1)

        assert {:ok, %Slot{phase: :idle, generation: 1, revision: 3}} =
                 ExRIM.close(runtime, key, 1)

        assert {:ok, %Slot{phase: :pending, generation: 2, revision: 4}} =
                 ExRIM.propose(runtime, key, 2)

        assert {:error, :stale_episode} = ExRIM.confirm(runtime, key, 1)
        assert {:error, :stale_episode} = ExRIM.close(runtime, key, 1)
      end)

    assert length(results) == length(keys)

    for key <- keys do
      assert {:ok, %Slot{phase: :pending, generation: 2, revision: 4}} =
               ExRIM.fetch(runtime, key)
    end

    assert {:ok, %Slot{phase: :idle, revision: 0}} = ExRIM.fetch(runtime, "unused")
  end

  test "competing inserts and updates each commit exactly once", %{table: table} do
    options = [table: table]
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}

    inserts = concurrent(1..32, fn _ -> ETS.compare_and_swap(@key, 0, proposed, options) end)
    assert Enum.count(inserts, &(&1 == :ok)) == 1
    assert Enum.count(inserts, &(&1 == :conflict)) == 31

    updates =
      concurrent(1..32, fn contender ->
        phase = if rem(contender, 2) == 0, do: :active, else: :idle
        next = %Slot{phase: phase, generation: 1, revision: 2}
        {ETS.compare_and_swap(@key, 1, next, options), next}
      end)

    assert [{:ok, winner}] = Enum.filter(updates, &match?({:ok, _}, &1))
    assert Enum.count(updates, &match?({:conflict, _}, &1)) == 31
    assert {:ok, ^winner} = ETS.load(@key, options)
  end

  test "an application GenServer updates an existing slot while the store owner is suspended", %{
    owner: owner,
    runtime: runtime
  } do
    assert {:ok, %Slot{phase: :pending, revision: 1}} = ExRIM.propose(runtime, @key, 1)
    client = start_supervised!({Client, runtime})
    :ok = :sys.suspend(owner)

    try do
      confirm = %Command{action: :confirm, key: @key, episode: 1}

      assert {:ok, %Slot{phase: :active, revision: 2}} = GenServer.call(client, confirm, 2_000)
    after
      :ok = :sys.resume(owner)
    end
  end

  @tag max_keys: 4
  test "concurrent first inserts stop at capacity and retired keys keep their protection", %{
    owner: owner,
    table: table,
    runtime: runtime
  } do
    keys = Enum.map(1..32, &"bounded/#{&1}")
    results = concurrent(keys, fn key -> {key, ExRIM.propose(runtime, key, 1)} end)

    committed = for {key, {:ok, %Slot{phase: :pending, revision: 1}}} <- results, do: key
    assert length(committed) == 4
    assert Enum.count(results, &match?({_, {:error, :capacity_exceeded}}, &1)) == 28
    assert {:ok, %{key_count: 4, max_keys: 4, memory_bytes: bytes}} = ETS.stats(owner)
    assert bytes > 0

    [key | _] = committed
    assert {:ok, %Slot{phase: :idle, generation: 1, revision: 2}} = ExRIM.close(runtime, key, 1)
    assert {:ok, %{key_count: 4}} = ETS.stats(owner)
    assert {:error, :capacity_exceeded} = ExRIM.propose(runtime, "bounded/overflow", 1)

    first_slot = %Slot{phase: :pending, generation: 1, revision: 1}
    assert :conflict = ETS.compare_and_swap(key, 0, first_slot, table: table)

    assert {:ok, %Slot{phase: :pending, generation: 2, revision: 3}} =
             ExRIM.propose(runtime, key, 2)

    assert {:error, :stale_episode} = ExRIM.confirm(runtime, key, 1)
    assert {:ok, %Slot{phase: :pending, generation: 2, revision: 3}} = ExRIM.fetch(runtime, key)
  end

  @tag max_keys: :infinity
  test "an unbounded table inserts while the owner is suspended", %{
    owner: owner,
    runtime: runtime
  } do
    assert {:ok, %{key_count: 0, max_keys: :infinity}} = ETS.stats(owner)
    :ok = :sys.suspend(owner)

    try do
      assert {:ok, %Slot{phase: :pending, revision: 1}} =
               Task.async(fn -> ExRIM.propose(runtime, @key, 1) end) |> Task.await(2_000)
    after
      :ok = :sys.resume(owner)
    end

    assert {:ok, %{key_count: 1, max_keys: :infinity}} = ETS.stats(owner)
  end

  test "handles to a stopped table do not address a replacement owner's table", %{
    owner: owner,
    table: old_table,
    runtime: old_runtime
  } do
    assert {:ok, _slot} = ExRIM.propose(old_runtime, @key, 1)
    assert {:ok, %{key_count: 1, max_keys: 100_000}} = ETS.stats(owner)
    stop_supervised!(:ets_owner)
    assert :undefined = :ets.info(old_table)

    replacement = start_supervised!({ETS, name: @owner_name}, id: :ets_owner)
    assert {:ok, new_table} = ETS.table(replacement)
    refute new_table == old_table
    assert {:ok, %{key_count: 0, max_keys: 100_000}} = ETS.stats(replacement)

    assert {:error, :store_unavailable} = ExRIM.fetch(old_runtime, @key)
    assert {:error, :store_unavailable} = ExRIM.confirm(old_runtime, @key, 1)

    update = %Slot{phase: :active, generation: 1, revision: 2}

    assert {:error, :store_unavailable} =
             ETS.compare_and_swap(@key, 1, update, table: old_table)

    new_runtime = ExRIM.new(store: {ETS, table: new_table})
    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} = ExRIM.fetch(new_runtime, @key)
  end

  defp concurrent(inputs, operation) do
    inputs
    |> Task.async_stream(operation, max_concurrency: 32, ordered: false)
    |> Enum.map(fn {:ok, result} -> result end)
  end
end

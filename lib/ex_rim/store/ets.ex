defmodule ExRIM.Store.ETS do
  @moduledoc """
  A supervised in-memory store with direct ETS operations from local callers.

  The owner process keeps the table alive. Use `store: {:ets, owner}` with
  `ExRIM.new/1` or pass the identifier from `table/1` as
  `store: {ExRIM.Store.ETS, table: table}`.
  Reads and updates to existing slots run in the calling process. By default,
  the owner admits up to 100,000 distinct keys and serializes first inserts to
  enforce that limit. Closed slots count toward the limit because they preserve
  the last generation. New keys return `{:error, :capacity_exceeded}` when the
  table is full.

  The identifier names one table lifetime. If the owner restarts, existing
  runtimes return `:store_unavailable` and a new runtime can use the new table.
  The table is public within the VM so callers can commit directly. Keep writes
  behind the store API to preserve slot revisions and retired generations.
  """

  use GenServer

  @behaviour ExRIM.Store

  alias ExRIM.{Slot, Store}

  @default_max_keys 100_000
  @insert_owner :__ex_rim_insert_owner__

  @typedoc "Options containing the table identifier issued by `table/1`."
  @type table_options :: [table: :ets.tid()]

  @doc "Builds a child specification for the ETS table owner."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    Supervisor.child_spec(super(opts), id: Keyword.get(opts, :name, __MODULE__))
  end

  @doc """
  Starts an owner for an empty table.

  Use the optional `:name` to register the owner process. Set
  `read_concurrency: true` for sustained concurrent reads. The default suits
  workloads that alternate reads and writes.

  The default uses uncompressed storage for the small relationship slots.
  Set `compressed: true` to opt into ETS compression.

  Set `:max_keys` to a nonnegative integer for the table's capacity, or to
  `:infinity` to allow first inserts directly from callers without a limit.
  """
  @spec start_link() :: GenServer.on_start()
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    opts =
      Keyword.validate!(opts, [
        :name,
        read_concurrency: false,
        compressed: false,
        max_keys: @default_max_keys
      ])

    {read_concurrency, opts} = Keyword.pop!(opts, :read_concurrency)
    {compressed, opts} = Keyword.pop!(opts, :compressed)
    {max_keys, server_opts} = Keyword.pop!(opts, :max_keys)

    unless is_boolean(read_concurrency) do
      raise ArgumentError, "expected :read_concurrency to be a boolean"
    end

    unless is_boolean(compressed) do
      raise ArgumentError, "expected :compressed to be a boolean"
    end

    unless max_keys == :infinity or (is_integer(max_keys) and max_keys >= 0) do
      raise ArgumentError, "expected :max_keys to be a nonnegative integer or :infinity"
    end

    GenServer.start_link(__MODULE__, {read_concurrency, max_keys, compressed}, server_opts)
  end

  @doc "Returns the table identifier for this owner process."
  @spec table(GenServer.server()) :: {:ok, :ets.tid()} | {:error, term()}
  def table(server), do: Store.call([server: server], :table, :read)

  @doc "Returns the relationship key count, configured capacity, and ETS table memory in bytes."
  @spec stats(GenServer.server()) ::
          {:ok,
           %{
             key_count: non_neg_integer(),
             max_keys: non_neg_integer() | :infinity,
             memory_bytes: non_neg_integer()
           }}
          | {:error, term()}
  def stats(server), do: Store.call([server: server], :stats, :read)

  @impl ExRIM.Store
  @doc "Reads a slot directly from the live table identified by `:table`."
  @spec load(Store.key(), table_options()) :: Store.load_result()
  def load(key, opts) do
    with :ok <- Store.validate_key(key),
         {:ok, table} <- table_option(opts) do
      read(table, key)
    end
  end

  @impl ExRIM.Store
  @doc "Atomically replaces a matching revision or inserts an absent key at revision zero."
  @spec compare_and_swap(Store.key(), non_neg_integer(), Slot.t(), table_options()) ::
          Store.write_result()
  def compare_and_swap(key, expected, slot, opts) do
    with :ok <- Store.validate_write(key, expected, slot),
         {:ok, table} <- table_option(opts) do
      write(table, key, expected, slot)
    end
  end

  @impl GenServer
  def init({read_concurrency, max_keys, compressed}) do
    options = [
      :set,
      :public,
      {:read_concurrency, read_concurrency},
      {:write_concurrency, :auto}
    ]

    options = if compressed, do: [:compressed | options], else: options
    table = :ets.new(__MODULE__, options)
    insert_owner = if max_keys == :infinity, do: :direct, else: self()
    true = :ets.insert(table, {@insert_owner, insert_owner})
    {:ok, %{table: table, max_keys: max_keys, key_count: 0}}
  end

  @impl GenServer
  def handle_call(:table, _from, state), do: {:reply, {:ok, state.table}, state}

  def handle_call(:stats, _from, state) do
    stats = %{
      key_count: :ets.info(state.table, :size) - 1,
      max_keys: state.max_keys,
      memory_bytes: :ets.info(state.table, :memory) * :erlang.system_info(:wordsize)
    }

    {:reply, {:ok, stats}, state}
  end

  def handle_call(
        {:insert, table, {key, _, _, _} = row},
        _from,
        %{table: table, max_keys: max_keys} = state
      )
      when is_integer(max_keys) do
    cond do
      state.key_count < max_keys ->
        if :ets.insert_new(table, row) do
          {:reply, :ok, %{state | key_count: state.key_count + 1}}
        else
          {:reply, :conflict, state}
        end

      :ets.member(table, key) ->
        {:reply, :conflict, state}

      true ->
        {:reply, {:error, :capacity_exceeded}, state}
    end
  end

  def handle_call({:insert, _table, _row}, _from, state) do
    {:reply, {:error, :store_unavailable}, state}
  end

  @spec table_option(table_options()) ::
          {:ok, :ets.tid()} | {:error, :invalid_store_table | :missing_store_table}
  defp table_option(opts) do
    case Keyword.fetch(opts, :table) do
      {:ok, table} when is_reference(table) -> {:ok, table}
      {:ok, _invalid} -> {:error, :invalid_store_table}
      :error -> {:error, :missing_store_table}
    end
  end

  defp read(table, key) do
    case :ets.lookup(table, key) do
      [{^key, revision, phase, generation}] ->
        {:ok, %Slot{phase: phase, generation: generation, revision: revision}}

      [] ->
        :not_found

      _invalid ->
        {:error, :invalid_slot}
    end
  rescue
    error in ArgumentError -> unavailable(table, error, __STACKTRACE__)
  end

  defp write(table, key, expected, slot) do
    row = {key, slot.revision, slot.phase, slot.generation}

    if expected == 0 do
      insert(table, row)
    else
      if :ets.select_replace(table, [{{key, expected, :_, :_}, [], [{row}]}]) == 1,
        do: :ok,
        else: :conflict
    end
  rescue
    error in ArgumentError -> unavailable(table, error, __STACKTRACE__)
  end

  defp insert(table, row) do
    case :ets.lookup(table, @insert_owner) do
      [{@insert_owner, :direct}] ->
        if :ets.insert_new(table, row), do: :ok, else: :conflict

      [{@insert_owner, owner}] when is_pid(owner) ->
        Store.call([server: owner], {:insert, table, row}, :write)

      _invalid ->
        {:error, :invalid_store_table}
    end
  end

  defp unavailable(table, error, stacktrace) do
    if :ets.info(table, :id) == :undefined do
      {:error, :store_unavailable}
    else
      reraise error, stacktrace
    end
  end
end

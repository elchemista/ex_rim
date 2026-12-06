defmodule ExRIM.Store.DETS do
  @moduledoc """
  A local disk store that synchronizes each successful update.

  Start it with an existing parent directory, a `path:` for the data file,
  and a fixed atom as its `table:` name. The optional `name:` registers the
  server with OTP. Supply `server: pid` or `server: name` to the runtime.
  The store's `timeout:` option defaults to five seconds.

  Give each file one writer. The adapter reserves the expanded path and
  table name within the running BEAM. Keep the same physical file exclusive
  across nodes, filesystem aliases, and direct DETS clients. Reopening the
  file recovers the last stored slot for each key, including idle slots.

  A disk write or sync failure returns a commit-unknown error. The server
  stops serving the table until restarted so callers can inspect the
  recovered state before attempting another write.
  """

  use GenServer

  @behaviour ExRIM.Store

  alias ExRIM.{Slot, Store}

  @record_version 1
  @checkpoint_chunk_size 256

  @doc "Builds a child specification for the local disk store owner."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    id = Keyword.get(opts, :name) || {__MODULE__, Keyword.get(opts, :table)}
    Supervisor.child_spec(super(opts), id: id)
  end

  @doc "Opens a local disk store and links it to the caller."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    with {:ok, opts} <- Keyword.validate(opts, [:path, :table, :name]),
         {:ok, path} <- path_option(opts),
         {:ok, table} <- table_option(opts) do
      GenServer.start_link(__MODULE__, {table, path}, Keyword.take(opts, [:name]))
    end
  end

  @doc """
  Creates a standalone DETS checkpoint at a new path.

  The owner serializes the copy with writes, including the records for
  closed relationships. It synchronizes and closes the copy before exposing
  it with an exclusive hard link, then synchronizes the destination directory.
  The existing destination is preserved and returns `:eexist`.

  The destination directory needs to exist on a filesystem that supports hard
  links and directory synchronization. This call waits for the entire copy.
  If directory synchronization fails after publishing, it returns
  `{:checkpoint_sync_unknown, reason}` inside the error.

  A checkpoint represents the store at the instant of the copy. If the
  original has accepted later commands, replay those writes or fence messages
  issued against the original before bringing the older checkpoint into use.
  """
  @spec checkpoint(GenServer.server(), Path.t()) :: :ok | {:error, term()}
  def checkpoint(server, destination) do
    with {:ok, path} <- expand_path(destination) do
      Store.call([server: server, timeout: :infinity], {:checkpoint, path}, :write)
    end
  end

  @impl ExRIM.Store
  @doc "Reads a persisted slot through the owner identified by `:server`."
  @spec load(Store.key(), Store.options()) :: Store.load_result()
  def load(key, opts) do
    with :ok <- Store.validate_key(key) do
      Store.call(opts, {:load, key}, :read)
    end
  end

  @impl ExRIM.Store
  @doc "Writes a matching revision and synchronizes the DETS table before returning success."
  @spec compare_and_swap(Store.key(), non_neg_integer(), Slot.t(), Store.options()) ::
          Store.write_result()
  def compare_and_swap(key, expected, slot, opts) do
    with :ok <- Store.validate_write(key, expected, slot) do
      Store.call(opts, {:compare_and_swap, key, expected, slot}, :write)
    end
  end

  @impl GenServer
  def init({table, path}) do
    Process.flag(:trap_exit, true)

    with :ok <- acquire_lock(:path, path),
         :ok <- acquire_lock(:table, table),
         :ok <- ensure_table_available(table),
         :ok <- open_table(table, path) do
      {:ok, %{table: table, path: path, failure: nil}}
    else
      {:error, _} = error ->
        release_lock(:table, table)
        release_lock(:path, path)
        error
    end
  end

  @impl GenServer
  def handle_call(_request, _from, %{failure: {:failed, reason}} = state) do
    {:reply, {:error, {:storage_unavailable, reason}}, state}
  end

  def handle_call({:load, key}, _from, state) do
    {:reply, lookup(state.table, key), state}
  end

  def handle_call({:compare_and_swap, key, expected, slot}, _from, state) do
    case revision(state.table, key) do
      {:ok, ^expected} -> persist(state, key, slot)
      {:ok, _other_revision} -> {:reply, :conflict, state}
      {:error, _} = error -> {:reply, error, state}
    end
  end

  def handle_call({:checkpoint, destination}, _from, state) do
    {:reply, checkpoint_table(state.table, destination), state}
  end

  @impl GenServer
  def terminate(_reason, state) do
    :dets.close(state.table)
    release_lock(:table, state.table)
    release_lock(:path, state.path)
    :ok
  end

  defp path_option(opts), do: expand_path(Keyword.get(opts, :path))

  defp expand_path(path) when is_binary(path) and byte_size(path) > 0 do
    if String.valid?(path) and :binary.match(path, <<0>>) == :nomatch do
      {:ok, Path.expand(path)}
    else
      {:error, :invalid_path}
    end
  end

  defp expand_path(_path), do: {:error, :invalid_path}

  defp table_option(opts) do
    case Keyword.get(opts, :table) do
      table when is_atom(table) and table not in [nil, :undefined] -> {:ok, table}
      _ -> {:error, :invalid_table}
    end
  end

  defp acquire_lock(kind, value) do
    if :global.set_lock(lock(kind, value), [node()], 0) do
      :ok
    else
      {:error, {:store_in_use, kind}}
    end
  end

  defp release_lock(kind, value), do: :global.del_lock(lock(kind, value), [node()])
  defp lock(kind, value), do: {{__MODULE__, kind, value}, self()}

  defp ensure_table_available(table) do
    if :dets.info(table, :filename) == :undefined do
      :ok
    else
      {:error, {:store_in_use, :table}}
    end
  end

  defp open_table(table, path) do
    case :dets.open_file(table, file: String.to_charlist(path), type: :set) do
      {:ok, ^table} -> :ok
      {:error, reason} -> {:error, {:dets_open, reason}}
    end
  end

  defp lookup(table, key) do
    case :dets.lookup(table, key) do
      [{^key, @record_version, phase, generation, revision}] ->
        slot = %Slot{phase: phase, generation: generation, revision: revision}

        if Slot.valid?(slot) and revision > 0 do
          {:ok, slot}
        else
          {:error, :invalid_snapshot}
        end

      [] ->
        :not_found

      {:error, reason} ->
        {:error, {:dets_read, reason}}

      _other_record ->
        {:error, :invalid_snapshot}
    end
  end

  defp revision(table, key) do
    case lookup(table, key) do
      {:ok, slot} -> {:ok, slot.revision}
      :not_found -> {:ok, 0}
      {:error, _} = error -> error
    end
  end

  defp persist(state, key, slot) do
    record = {key, @record_version, slot.phase, slot.generation, slot.revision}

    with :ok <- :dets.insert(state.table, record),
         :ok <- :dets.sync(state.table) do
      {:reply, :ok, state}
    else
      {:error, reason} ->
        {:reply, {:error, {:commit_unknown, reason}}, %{state | failure: {:failed, reason}}}
    end
  end

  defp checkpoint_table(source, destination) do
    directory = Path.dirname(destination)
    unique = System.unique_integer([:positive, :monotonic])
    staging = Path.join(directory, ".ex-rim-checkpoint-#{System.pid()}-#{unique}")
    staged_file = Path.join(staging, "snapshot.dets")

    with :ok <- unoccupied(destination),
         :ok <- File.mkdir(staging) do
      try do
        with :ok <- write_checkpoint(source, staged_file),
             :ok <- File.ln(staged_file, destination) do
          sync_checkpoint_directory(directory)
        end
      after
        File.rm(staged_file)
        File.rmdir(staging)
      end
    end
  end

  defp unoccupied(destination) do
    case File.lstat(destination) do
      {:ok, _stat} -> {:error, :eexist}
      {:error, :enoent} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp write_checkpoint(source, staged_file) do
    backup = make_ref()

    with :ok <- open_table(backup, staged_file) do
      copied =
        with :ok <- copy_rows(source, backup),
             do: :dets.sync(backup)

      closed = :dets.close(backup)
      with :ok <- copied, do: closed
    end
  end

  defp copy_rows(source, backup) do
    with :ok <- :dets.safe_fixtable(source, true) do
      try do
        source
        |> :dets.match_object(:_, @checkpoint_chunk_size)
        |> write_chunks(backup)
      after
        :dets.safe_fixtable(source, false)
      end
    end
  end

  defp write_chunks(:"$end_of_table", _backup), do: :ok
  defp write_chunks({:error, _reason} = error, _backup), do: error

  defp write_chunks({rows, continuation}, backup) do
    with :ok <- :dets.insert(backup, rows) do
      write_chunks(:dets.match_object(continuation), backup)
    end
  end

  defp sync_checkpoint_directory(directory) do
    result =
      with {:ok, descriptor} <- :file.open(directory, [:read, :raw, :directory]) do
        try do
          :file.sync(descriptor)
        after
          :file.close(descriptor)
        end
      end

    case result do
      :ok -> :ok
      {:error, reason} -> {:error, {:checkpoint_sync_unknown, reason}}
    end
  end
end

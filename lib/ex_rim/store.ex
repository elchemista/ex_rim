defmodule ExRIM.Store do
  @moduledoc """
  Storage contract for relationship slots.

  Reads and compare-and-swap writes are atomic for each key. A missing key
  has revision zero. An update from revision `n` commits a slot at revision
  `n + 1` only if the stored revision still equals `n` at commit time.

  Persist idle slots after an episode closes. Their generation is the
  high-water mark used to reject old commands.
  """

  alias ExRIM.{Command, Slot}

  @typedoc "A canonical relationship key."
  @type key :: Command.key()

  @typedoc "Adapter-specific connection, table, or process options."
  @type options :: keyword()

  @typedoc "A consistent slot snapshot, an absent key, or a storage error."
  @type load_result :: {:ok, Slot.t()} | :not_found | {:error, term()}

  @typedoc "A committed write, a revision conflict, or a storage error."
  @type write_result :: :ok | :conflict | {:error, term()}

  @doc "Reads the current slot for a key or returns `:not_found`."
  @callback load(key(), options()) :: load_result()

  @doc """
  Atomically compare the current revision and write the supplied slot.

  Return `:conflict` only for a revision mismatch. Return `:ok` after the
  adapter's documented commit boundary. Report storage and indeterminate
  commit failures as errors so the runtime can surface them to the caller.
  """
  @callback compare_and_swap(key(), non_neg_integer(), Slot.t(), options()) ::
              write_result()

  @doc false
  @spec validate_write(term(), term(), term()) :: :ok | {:error, :invalid_key | :invalid_write}
  def validate_write(key, expected, slot) do
    with :ok <- validate_key(key) do
      if is_integer(expected) and expected >= 0 and Slot.valid?(slot) and
           slot.revision == expected + 1 do
        :ok
      else
        {:error, :invalid_write}
      end
    end
  end

  @doc false
  @spec validate_key(term()) :: :ok | {:error, :invalid_key}
  def validate_key(key) when is_binary(key) and byte_size(key) > 0, do: :ok
  def validate_key(_key), do: {:error, :invalid_key}

  @doc false
  @spec call(options(), message :: term(), :read | :write) :: term()
  def call(opts, message, operation) do
    with {:ok, server} <- Keyword.fetch(opts, :server),
         :ok <- validate_server(server),
         {:ok, timeout} <- call_timeout(opts) do
      call_server(server, message, timeout, operation)
    else
      :error -> {:error, :missing_store_server}
      {:error, _} = error -> error
    end
  end

  defp validate_server(server) when is_pid(server), do: :ok
  defp validate_server(server) when is_atom(server) and server != nil, do: :ok
  defp validate_server({:global, _name}), do: :ok
  defp validate_server({:via, module, _name}) when is_atom(module), do: :ok
  defp validate_server({name, node}) when is_atom(name) and is_atom(node), do: :ok
  defp validate_server(_server), do: {:error, :invalid_store_server}

  defp call_timeout(opts) do
    case Keyword.get(opts, :timeout, 5_000) do
      :infinity -> {:ok, :infinity}
      timeout when is_integer(timeout) and timeout in 0..4_294_967_295 -> {:ok, timeout}
      _ -> {:error, :invalid_store_timeout}
    end
  end

  defp call_server(server, message, timeout, operation) do
    GenServer.call(server, message, timeout)
  catch
    :exit, {reason, {GenServer, :call, _}} -> call_failure(operation, reason)
    :exit, reason -> call_failure(operation, reason)
  end

  defp call_failure(_operation, :noproc), do: {:error, :store_unavailable}
  defp call_failure(:read, reason), do: {:error, {:store_call_failed, reason}}
  defp call_failure(:write, reason), do: {:error, {:commit_unknown, reason}}
end

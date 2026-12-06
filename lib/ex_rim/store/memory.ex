defmodule ExRIM.Store.Memory do
  @moduledoc """
  A supervised in-memory store.

  Each server maintains an independent set of slots. Use `server: pid` or
  `server: name` as the store option. OTP registration can be configured
  with `name:` when starting the server. Calls time out after five seconds
  by default. Override this with the store option `timeout:`.

  Slots and the retained generation marks live for the lifetime of the server.
  """

  use GenServer

  @behaviour ExRIM.Store

  alias ExRIM.Store

  @doc "Builds a child specification for an empty memory store."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    Supervisor.child_spec(super(opts), id: Keyword.get(opts, :name, __MODULE__))
  end

  @doc "Starts an empty store and links it to the caller."
  @spec start_link() :: GenServer.on_start()
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, %{}, Keyword.validate!(opts, [:name]))
  end

  @impl ExRIM.Store
  @doc "Reads a slot from the process identified by the `:server` option."
  @spec load(Store.key(), Store.options()) :: Store.load_result()
  def load(key, opts) do
    with :ok <- Store.validate_key(key) do
      Store.call(opts, {:load, key}, :read)
    end
  end

  @impl ExRIM.Store
  @doc "Serializes a conditional slot replacement through the store process."
  @spec compare_and_swap(Store.key(), non_neg_integer(), ExRIM.Slot.t(), Store.options()) ::
          Store.write_result()
  def compare_and_swap(key, expected, slot, opts) do
    with :ok <- Store.validate_write(key, expected, slot) do
      Store.call(opts, {:compare_and_swap, key, expected, slot}, :write)
    end
  end

  @impl GenServer
  def init(slots), do: {:ok, slots}

  @impl GenServer
  def handle_call({:load, key}, _from, slots) do
    result =
      case Map.fetch(slots, key) do
        {:ok, slot} -> {:ok, slot}
        :error -> :not_found
      end

    {:reply, result, slots}
  end

  def handle_call({:compare_and_swap, key, expected, slot}, _from, slots) do
    revision =
      case Map.fetch(slots, key) do
        {:ok, current} -> current.revision
        :error -> 0
      end

    if revision == expected do
      {:reply, :ok, Map.put(slots, key, slot)}
    else
      {:reply, :conflict, slots}
    end
  end
end

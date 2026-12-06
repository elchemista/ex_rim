defmodule ExRIM.Store.Postgres do
  @moduledoc """
  A PostgreSQL store for relationship slots.

  Run the SQL in `priv/postgres/schema.sql` as a migration. Configure the
  runtime with `store: {ExRIM.Store.Postgres, connection: pool, namespace: "service"}`.
  The application supervises the connection or pool and provides the query driver.
  The `:driver` option defaults to `Postgrex` and accepts a module implementing
  the same `query/4` interface and result fields. The `:timeout` option defaults
  to 5,000 milliseconds.

  Use the database primary and an autocommit connection or pool. Each write
  consists of one parameterized statement. First insertion relies on the
  composite primary key. Replacement checks the existing revision in SQL.
  A write reports success when the driver acknowledges its commit. PostgreSQL's
  commit and replication settings control when that acknowledgement is durable.

  A driver error during a write returns `{:error, {:commit_unknown, reason}}`.
  The adapter preserves idle slots and bounds their counters to PostgreSQL's
  signed `bigint` range.
  """

  @behaviour ExRIM.Store

  alias ExRIM.{Slot, Store}

  @max_bigint 9_223_372_036_854_775_807
  @default_timeout 5_000

  @load """
  SELECT phase, generation, revision
  FROM ex_rim_slots
  WHERE namespace = $1 AND relationship_key = $2
  """

  @insert """
  INSERT INTO ex_rim_slots (namespace, relationship_key, phase, generation, revision)
  VALUES ($1, $2, $3, $4, $5)
  ON CONFLICT (namespace, relationship_key) DO NOTHING
  """

  @replace """
  UPDATE ex_rim_slots
  SET phase = $3, generation = $4, revision = $5
  WHERE namespace = $1 AND relationship_key = $2 AND revision = $6
  """

  @impl ExRIM.Store
  @doc "Reads the slot identified by the configured namespace and relationship key."
  @spec load(Store.key(), Store.options()) :: Store.load_result()
  def load(key, options) do
    with :ok <- Store.validate_key(key),
         {:ok, config} <- configuration(options) do
      case query(config, @load, [config.namespace, key]) do
        {:ok, %{rows: []}} ->
          :not_found

        {:ok, %{rows: [[phase, generation, revision]]}} ->
          decode(phase, generation, revision)

        {:ok, _unexpected} ->
          {:error, :invalid_postgres_result}

        {:error, reason} ->
          {:error, {:postgres, reason}}
      end
    end
  end

  @impl ExRIM.Store
  @doc "Inserts or conditionally updates a relationship slot in a single SQL statement."
  @spec compare_and_swap(Store.key(), non_neg_integer(), Slot.t(), Store.options()) ::
          Store.write_result()
  def compare_and_swap(key, expected, slot, options) do
    with :ok <- Store.validate_write(key, expected, slot),
         :ok <- check_bigint(slot),
         {:ok, config} <- configuration(options) do
      params = [config.namespace, key, Atom.to_string(slot.phase), slot.generation, slot.revision]

      case expected do
        0 -> write(config, @insert, params)
        revision -> write(config, @replace, params ++ [revision])
      end
    end
  end

  defp configuration(options) do
    namespace = Keyword.get(options, :namespace)
    connection = Keyword.get(options, :connection)
    driver = Keyword.get(options, :driver, Postgrex)
    timeout = Keyword.get(options, :timeout, @default_timeout)

    cond do
      not (is_binary(namespace) and byte_size(namespace) > 0) ->
        {:error, :invalid_postgres_namespace}

      not valid_connection?(connection) ->
        {:error, :invalid_postgres_connection}

      not valid_driver?(driver) ->
        {:error, :invalid_postgres_driver}

      timeout != :infinity and not (is_integer(timeout) and timeout in 0..4_294_967_295) ->
        {:error, :invalid_store_timeout}

      true ->
        {:ok, %{connection: connection, namespace: namespace, driver: driver, timeout: timeout}}
    end
  end

  defp valid_connection?(pid) when is_pid(pid), do: true
  defp valid_connection?(name) when is_atom(name) and not is_nil(name), do: true
  defp valid_connection?({:via, module, _name}) when is_atom(module), do: true
  defp valid_connection?({:global, _name}), do: true
  defp valid_connection?({name, node}) when is_atom(name) and is_atom(node), do: true
  defp valid_connection?(_connection), do: false

  defp valid_driver?(driver) when is_atom(driver) do
    Code.ensure_loaded?(driver) and function_exported?(driver, :query, 4)
  end

  defp valid_driver?(_driver), do: false

  defp check_bigint(%Slot{generation: generation, revision: revision})
       when generation <= @max_bigint and revision <= @max_bigint,
       do: :ok

  defp check_bigint(_slot), do: {:error, :postgres_counter_out_of_range}

  defp decode(phase, generation, revision) do
    slot = %Slot{phase: decode_phase(phase), generation: generation, revision: revision}

    if Slot.valid?(slot) and revision > 0 and check_bigint(slot) == :ok do
      {:ok, slot}
    else
      {:error, :invalid_slot}
    end
  end

  defp decode_phase("idle"), do: :idle
  defp decode_phase("pending"), do: :pending
  defp decode_phase("active"), do: :active
  defp decode_phase(_phase), do: nil

  defp write(config, statement, params) do
    case query(config, statement, params) do
      {:ok, %{num_rows: 1}} -> :ok
      {:ok, %{num_rows: 0}} -> :conflict
      {:ok, _unexpected} -> {:error, {:commit_unknown, :invalid_postgres_result}}
      {:error, reason} -> {:error, {:commit_unknown, reason}}
    end
  end

  defp query(config, statement, params) do
    case config.driver.query(config.connection, statement, params, timeout: config.timeout) do
      {:ok, _result} = success -> success
      {:error, _reason} = error -> error
      _unexpected -> {:error, :invalid_postgres_result}
    end
  catch
    :exit, reason -> {:error, reason}
  end
end

defmodule ExRIM.PostgresStoreTest do
  @moduledoc "Checks SQL adapter requests, result validation, and uncertain commits."

  use ExUnit.Case, async: true

  alias ExRIM.Slot
  alias ExRIM.Store.Postgres

  defmodule Driver do
    @moduledoc "Records SQL requests and supplies responses configured by each test."

    @doc "Reports the query to the test process and returns its scripted response."
    @spec query(pid(), String.t(), [term()], keyword()) :: term()
    def query(connection, statement, params, options) do
      send(connection, {:query, statement, params, options})

      case Process.get(__MODULE__) do
        respond when is_function(respond, 1) -> respond.(statement)
        response -> response
      end
    end
  end

  setup do
    %{options: [connection: self(), namespace: <<0, 255>>, driver: Driver, timeout: 123]}
  end

  test "loads binary keys within the requested namespace and decodes an idle slot", %{
    options: opts
  } do
    key = <<1, 0, 255>>
    respond({:ok, %{rows: [["idle", 1, 2]]}})

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: 2}} = Postgres.load(key, opts)
    assert_receive {:query, sql, [<<0, 255>>, ^key], [timeout: 123]}
    assert sql =~ "WHERE namespace = $1 AND relationship_key = $2"

    respond({:ok, %{rows: []}})
    assert :not_found = Postgres.load(key, opts)
  end

  test "rejects malformed or empty persisted slots", %{options: opts} do
    for row <- [["other", 1, 1], ["pending", 1, 2], ["idle", 0, 0]] do
      respond({:ok, %{rows: [row]}})
      assert {:error, :invalid_slot} = Postgres.load("key", opts)
    end
  end

  test "writes use the composite key and compare the expected revision", %{options: opts} do
    pending = %Slot{phase: :pending, generation: 1, revision: 1}
    retired = %Slot{phase: :idle, generation: 1, revision: 2}
    respond({:ok, %{num_rows: 1}})

    assert :ok = Postgres.compare_and_swap("key", 0, pending, opts)
    assert_receive {:query, insert, [<<0, 255>>, "key", "pending", 1, 1], [timeout: 123]}
    assert insert =~ "ON CONFLICT (namespace, relationship_key) DO NOTHING"

    assert :ok = Postgres.compare_and_swap("key", 1, retired, opts)
    assert_receive {:query, update, [<<0, 255>>, "key", "idle", 1, 2, 1], [timeout: 123]}
    assert update =~ "WHERE namespace = $1 AND relationship_key = $2 AND revision = $6"
  end

  test "a zero-row update conflicts while a failed or ambiguous result is never retried", %{
    options: opts
  } do
    pending = %Slot{phase: :pending, generation: 1, revision: 1}

    respond({:ok, %{num_rows: 0}})
    assert :conflict = Postgres.compare_and_swap("key", 0, pending, opts)
    assert_receive {:query, _, _, _}

    respond(fn
      "SELECT" <> _ -> {:ok, %{rows: []}}
      "INSERT" <> _ -> {:error, :disconnected}
    end)

    runtime = ExRIM.new(store: {Postgres, opts})
    assert {:error, {:commit_unknown, :disconnected}} = ExRIM.propose(runtime, "key", 1)
    assert_receive {:query, "SELECT" <> _, _, _}
    assert_receive {:query, "INSERT" <> _, _, _}
    refute_receive {:query, _, _, _}, 0

    respond({:ok, %{num_rows: 2}})

    assert {:error, {:commit_unknown, :invalid_postgres_result}} =
             Postgres.compare_and_swap("key", 0, pending, opts)
  end

  test "validates bigint range and configuration before sending a query", %{options: opts} do
    generation = 4_611_686_018_427_387_904
    slot = %Slot{phase: :active, generation: generation, revision: generation * 2}

    assert {:error, :postgres_counter_out_of_range} =
             Postgres.compare_and_swap("key", slot.revision - 1, slot, opts)

    assert {:error, :invalid_postgres_namespace} =
             Postgres.load("key", Keyword.delete(opts, :namespace))

    refute_receive {:query, _, _, _}, 0
  end

  defp respond(value), do: Process.put(Driver, value)
end

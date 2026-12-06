defmodule ExRIM.DETSStoreTest do
  @moduledoc "Checks durable slot recovery, checkpoints, and exclusive ownership."

  use ExUnit.Case, async: true

  alias ExRIM.Slot
  alias ExRIM.Store.DETS

  @key "connection/a-b"
  @table :ex_rim_dets_restart_test

  setup do
    unique = System.unique_integer([:positive, :monotonic])
    directory = Path.join(System.tmp_dir!(), "ex-rim-#{System.pid()}-#{unique}")
    File.mkdir!(directory)
    on_exit(fn -> File.rm_rf!(directory) end)
    %{tmp_dir: directory}
  end

  test "a retired generation survives reopening the durable store", %{tmp_dir: directory} do
    options = [table: @table, path: Path.join(directory, "relationships.dets")]
    first_store = start_supervised!({DETS, options}, id: :initial_store)
    first = ExRIM.new(store: {DETS, server: first_store})

    assert {:ok, _slot} = ExRIM.propose(first, @key, 1)
    assert {:ok, _slot} = ExRIM.confirm(first, @key, 1)

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: 3} = retired} =
             ExRIM.close(first, @key, 1)

    stop_supervised!(:initial_store)

    reopened_store = start_supervised!({DETS, options}, id: :reopened_store)
    reopened = ExRIM.new(store: {DETS, server: reopened_store})

    assert {:ok, ^retired} = ExRIM.fetch(reopened, @key)
    assert {:error, :stale_episode} = ExRIM.propose(reopened, @key, 1)

    assert {:ok, %Slot{phase: :pending, generation: 2, revision: 4} = pending} =
             ExRIM.propose(reopened, @key, 2)

    assert {:error, :stale_episode} = ExRIM.confirm(reopened, @key, 1)
    assert {:ok, ^pending} = ExRIM.fetch(reopened, @key)
  end

  test "a checkpoint reopens independently and preserves retired generations", %{
    tmp_dir: directory
  } do
    live_path = Path.join(directory, "live.dets")
    backup_path = Path.join(directory, "backup.dets")
    source = start_supervised!({DETS, table: @table, path: live_path})
    runtime = ExRIM.new(store: {DETS, server: source})

    assert {:ok, _slot} = ExRIM.propose(runtime, @key, 1)
    assert {:ok, retired} = ExRIM.close(runtime, @key, 1)
    assert {:ok, pending} = ExRIM.propose(runtime, "another/key", 1)

    assert :ok = DETS.checkpoint(source, backup_path)
    assert {:ok, _slot} = ExRIM.propose(runtime, @key, 2)
    assert {:ok, _slot} = ExRIM.confirm(runtime, "another/key", 1)
    assert {:error, :eexist} = DETS.checkpoint(source, backup_path)
    assert {:error, :eexist} = DETS.checkpoint(source, live_path)
    assert Enum.sort(File.ls!(directory)) == ["backup.dets", "live.dets"]

    restored = start_supervised!({DETS, table: :ex_rim_dets_backup_test, path: backup_path})
    backup = ExRIM.new(store: {DETS, server: restored})

    assert {:ok, ^retired} = ExRIM.fetch(backup, @key)
    assert {:ok, ^pending} = ExRIM.fetch(backup, "another/key")
    assert {:error, :stale_episode} = ExRIM.propose(backup, @key, 1)
    assert {:error, :stale_episode} = ExRIM.confirm(backup, @key, 1)
  end

  @tag capture_log: true
  test "a durable store rejects a second owner for its path or table", %{tmp_dir: directory} do
    path = Path.join(directory, "store.dets")
    owner = start_supervised!({DETS, [table: @table, path: path]}, id: :owner)

    assert {:error, {{:store_in_use, :path}, _child}} =
             start_supervised({DETS, [table: :ex_rim_dets_other_test, path: path]},
               id: :same_path
             )

    assert {:error, {{:store_in_use, :table}, _child}} =
             start_supervised({DETS, [table: @table, path: Path.join(directory, "other.dets")]},
               id: :same_table
             )

    runtime = ExRIM.new(store: {DETS, server: owner})

    assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1}} =
             ExRIM.propose(runtime, @key, 1)
  end
end

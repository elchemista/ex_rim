defmodule ExRIMTest do
  @moduledoc "Checks episode lifecycles, replay safety, and concurrent commits."

  use ExUnit.Case, async: true

  alias ExRIM.{Command, Slot}
  alias ExRIM.Store.Memory

  @key "connection/a-b"
  @other_key "connection/b-c"

  setup do
    store = start_supervised!({Memory, []})
    %{runtime: ExRIM.new(store: {Memory, server: store}), store: store}
  end

  test "an old confirmation leaves the new proposal untouched", %{runtime: runtime} do
    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} = ExRIM.fetch(runtime, @key)

    assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1}} =
             ExRIM.propose(runtime, @key, 1)

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: 2}} =
             ExRIM.close(runtime, @key, 1)

    assert {:ok, %Slot{phase: :pending, generation: 2, revision: 3} = pending} =
             ExRIM.propose(runtime, @key, 2)

    assert {:error, :stale_episode} = ExRIM.confirm(runtime, @key, 1)
    assert {:error, :stale_episode} = ExRIM.close(runtime, @key, 1)
    assert {:ok, ^pending} = ExRIM.fetch(runtime, @key)

    assert {:ok, %Slot{phase: :active, generation: 2, revision: 4} = active} =
             ExRIM.confirm(runtime, @key, 2)

    assert {:error, :not_pending} = ExRIM.confirm(runtime, @key, 2)
    assert {:ok, ^active} = ExRIM.fetch(runtime, @key)

    assert {:ok, %Slot{phase: :idle, generation: 2, revision: 5} = retired} =
             ExRIM.close(runtime, @key, 2)

    assert {:error, :stale_episode} = ExRIM.propose(runtime, @key, 2)
    assert {:error, :stale_episode} = ExRIM.confirm(runtime, @key, 2)
    assert {:ok, ^retired} = ExRIM.fetch(runtime, @key)
  end

  test "an absent proposal or a gap in its generation makes no changes", %{runtime: runtime} do
    assert {:error, :episode_mismatch} = ExRIM.confirm(runtime, @key, 1)
    assert {:error, :episode_mismatch} = ExRIM.close(runtime, @key, 1)
    assert {:error, :episode_mismatch} = ExRIM.propose(runtime, @key, 2)
    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} = ExRIM.fetch(runtime, @key)
  end

  test "invalid commands leave the underlying key untouched", %{runtime: runtime} do
    for {action, key, episode} <- [
          {:publish, @key, 1},
          {:propose, "", 1},
          {:propose, @key, 0},
          {:propose, @key, 1.0}
        ] do
      assert {:error, :invalid_command} =
               ExRIM.execute(runtime, %Command{action: action, key: key, episode: episode})
    end

    assert {:error, :invalid_command} = ExRIM.execute(runtime, :invalid)
    assert {:error, :invalid_key} = ExRIM.fetch(runtime, "")
    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} = ExRIM.fetch(runtime, @key)
  end

  test "commands on different keys yield the same slots in either order", %{runtime: first} do
    other_store = start_supervised!({Memory, []}, id: :other_store)
    second = ExRIM.new(store: {Memory, server: other_store})

    for runtime <- [first, second] do
      assert {:ok, _slot} = ExRIM.propose(runtime, @key, 1)
    end

    assert {:ok, _slot} = ExRIM.confirm(first, @key, 1)
    assert {:ok, _slot} = ExRIM.propose(first, @other_key, 1)
    assert {:ok, _slot} = ExRIM.propose(second, @other_key, 1)
    assert {:ok, _slot} = ExRIM.confirm(second, @key, 1)

    for key <- [@key, @other_key] do
      assert ExRIM.fetch(first, key) == ExRIM.fetch(second, key)
    end
  end

  test "two writes based on the same revision cannot both commit", %{store: store} do
    options = [server: store]
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}

    assert :not_found = Memory.load(@key, options)
    assert :ok = Memory.compare_and_swap(@key, 0, proposed, options)
    assert :conflict = Memory.compare_and_swap(@key, 0, proposed, options)
    assert {:ok, ^proposed} = Memory.load(@key, options)
  end

  test "a timed-out write may still commit", %{store: store} do
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}
    :ok = :sys.suspend(store)

    try do
      assert {:error, {:commit_unknown, :timeout}} =
               Memory.compare_and_swap(@key, 0, proposed, server: store, timeout: 0)
    after
      :ok = :sys.resume(store)
    end

    assert {:ok, ^proposed} = Memory.load(@key, server: store)
  end

  test "concurrent proposals for one generation commit exactly once", %{runtime: runtime} do
    outcomes =
      1..32
      |> Task.async_stream(fn _ -> ExRIM.propose(runtime, @key, 1) end,
        max_concurrency: 32,
        ordered: false
      )
      |> Enum.map(fn {:ok, outcome} -> outcome end)

    assert Enum.count(outcomes, &match?({:ok, %Slot{}}, &1)) == 1
    assert Enum.count(outcomes, &match?({:error, :stale_episode}, &1)) == 31
    assert {:ok, %Slot{phase: :pending, generation: 1, revision: 1}} = ExRIM.fetch(runtime, @key)
  end

  test "a racing confirmation and closure cannot leave an active episode", %{runtime: runtime} do
    assert {:ok, _slot} = ExRIM.propose(runtime, @key, 1)

    confirm = Task.async(fn -> ExRIM.confirm(runtime, @key, 1) end)
    close = Task.async(fn -> ExRIM.close(runtime, @key, 1) end)

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: revision}} = Task.await(close)

    assert {:ok, %Slot{phase: :idle, generation: 1, revision: ^revision}} =
             ExRIM.fetch(runtime, @key)

    case Task.await(confirm) do
      {:ok, %Slot{phase: :active, generation: 1, revision: 2}} -> assert revision == 3
      {:error, :stale_episode} -> assert revision == 2
    end
  end
end

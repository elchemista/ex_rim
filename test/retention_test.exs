defmodule ExRIM.RetentionTest do
  @moduledoc "Verifies ETS slot retention under repeated lifecycles and distinct-key churn."

  use ExUnit.Case, async: true

  alias ExRIM.Slot
  alias ExRIM.Store.ETS

  test "reopening the same relationships retains one slot per key across a long workload" do
    keys = ["membership/a", "membership/b", "membership/c"]
    {owner, runtime} = start_store(length(keys))

    Enum.each(1..10, fn batch ->
      Enum.each(((batch - 1) * 50 + 1)..(batch * 50), fn episode ->
        Enum.each(keys, &complete_episode(runtime, &1, episode))
      end)

      assert {:ok, %{key_count: 3, max_keys: 3}} = ETS.stats(owner)
    end)

    Enum.each(keys, fn key ->
      assert {:ok, %Slot{phase: :idle, revision: 1_500, generation: 500}} =
               ExRIM.fetch(runtime, key)

      assert {:error, :stale_episode} = ExRIM.confirm(runtime, key, 250)
      assert {:error, :stale_episode} = ExRIM.close(runtime, key, 500)
    end)
  end

  test "distinct closed keys consume capacity without preventing another episode at those keys" do
    {owner, runtime} = start_store(128)
    keys = Enum.map(1..128, &"churn/#{&1}")

    Enum.each(keys, &complete_episode(runtime, &1, 1))
    assert {:ok, %{key_count: 128, max_keys: 128}} = ETS.stats(owner)

    Enum.each(129..256, fn index ->
      key = "churn/#{index}"
      assert {:error, :capacity_exceeded} = ExRIM.propose(runtime, key, 1)
      assert {:ok, %Slot{phase: :idle, revision: 0, generation: 0}} = ExRIM.fetch(runtime, key)
    end)

    Enum.each(keys, fn key ->
      assert {:ok, %Slot{phase: :pending, generation: 2, revision: 4}} =
               ExRIM.propose(runtime, key, 2)

      assert {:error, :stale_episode} = ExRIM.close(runtime, key, 1)

      assert {:ok, %Slot{phase: :idle, generation: 2, revision: 5}} =
               ExRIM.close(runtime, key, 2)
    end)

    assert {:ok, %{key_count: 128, max_keys: 128}} = ETS.stats(owner)
  end

  defp start_store(max_keys) do
    owner = start_supervised!({ETS, max_keys: max_keys})
    assert {:ok, table} = ETS.table(owner)
    {owner, ExRIM.new(store: {ETS, table: table})}
  end

  defp complete_episode(runtime, key, episode) do
    assert {:ok, %Slot{phase: :pending, generation: ^episode}} =
             ExRIM.propose(runtime, key, episode)

    assert {:ok, %Slot{phase: :active, generation: ^episode}} =
             ExRIM.confirm(runtime, key, episode)

    assert {:ok, %Slot{phase: :idle, generation: ^episode}} =
             ExRIM.close(runtime, key, episode)
  end
end

defmodule ExRIM.StoreContractTest do
  @moduledoc "Checks adapter failures, policy results, and compare-and-swap retry semantics."

  use ExUnit.Case, async: true

  alias ExRIM.{Command, Slot}

  @key "connection/a-b"

  defmodule ScriptedStore do
    @moduledoc "A store fixture that matches requests against a test script."

    @behaviour ExRIM.Store

    @impl true
    def load(key, opts), do: respond(opts, {:load, key})

    @impl true
    def compare_and_swap(key, expected, next, opts) do
      respond(opts, {:compare_and_swap, key, expected, next})
    end

    defp respond(opts, call) do
      Agent.get_and_update(Keyword.fetch!(opts, :script), fn
        [{^call, response} | rest] -> {response, rest}
        rest -> {{:error, {:unexpected_call, call}}, rest}
      end)
    end
  end

  defmodule PendingClosure do
    @moduledoc "A test policy that allows closing a pending episode only."

    defstruct []
  end

  defimpl ExRIM.Protocol, for: PendingClosure do
    @moduledoc "Rejects closure once the episode is active."

    @impl true
    def admit(_policy, %Command{action: :close}, %Slot{phase: :active}, _context),
      do: {:error, :active_episode}

    def admit(_policy, _command, _slot, _context), do: :ok
  end

  defmodule InvalidPolicy do
    @moduledoc "A fixture that deliberately violates the admission contract."

    defstruct []
  end

  defimpl ExRIM.Protocol, for: InvalidPolicy do
    @moduledoc "Returns an invalid admission result to test defensive validation."

    @impl true
    def admit(_policy, _command, _slot, _context), do: :invalid_admission
  end

  test "a CAS conflict reloads and revalidates the confirmation" do
    pending = %Slot{phase: :pending, generation: 1, revision: 1}
    active = %Slot{phase: :active, generation: 1, revision: 2}
    reopened = %Slot{phase: :pending, generation: 2, revision: 3}

    {runtime, script} =
      scripted([
        {{:load, @key}, {:ok, pending}},
        {{:compare_and_swap, @key, 1, active}, :conflict},
        {{:load, @key}, {:ok, reopened}}
      ])

    assert {:error, :stale_episode} = ExRIM.confirm(runtime, @key, 1)
    assert Agent.get(script, & &1) == []
  end

  test "a CAS retry rechecks the protocol against the fresh slot" do
    pending = %Slot{phase: :pending, generation: 1, revision: 1}
    retired = %Slot{phase: :idle, generation: 1, revision: 2}
    active = %Slot{phase: :active, generation: 1, revision: 2}

    {runtime, script} =
      scripted(
        [
          {{:load, @key}, {:ok, pending}},
          {{:compare_and_swap, @key, 1, retired}, :conflict},
          {{:load, @key}, {:ok, active}}
        ],
        1,
        protocol: %PendingClosure{}
      )

    assert {:error, {:protocol_rejected, :active_episode}} = ExRIM.close(runtime, @key, 1)
    assert Agent.get(script, & &1) == []
  end

  test "a conflict retry consumes only the configured budget" do
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}

    attempt = [
      {{:load, @key}, :not_found},
      {{:compare_and_swap, @key, 0, proposed}, :conflict}
    ]

    for retries <- [0, 2] do
      {runtime, script} =
        scripted(List.duplicate(attempt, retries + 1) |> Enum.concat(), retries)

      assert {:error, :conflict} = ExRIM.propose(runtime, @key, 1)
      assert Agent.get(script, & &1) == []
    end
  end

  test "rejects a malformed slot before attempting a write" do
    invalid_slot = %Slot{phase: :pending, generation: 1, revision: -1}
    {runtime, script} = scripted([{{:load, @key}, {:ok, invalid_slot}}])

    assert {:error, :invalid_slot} = ExRIM.confirm(runtime, @key, 1)
    assert Agent.get(script, & &1) == []
  end

  test "rejects an invalid policy result before attempting a write" do
    {runtime, script} =
      scripted([{{:load, @key}, :not_found}], 0, protocol: %InvalidPolicy{})

    assert {:error, :invalid_protocol_response} = ExRIM.propose(runtime, @key, 1)
    assert Agent.get(script, & &1) == []
  end

  test "an ambiguous write error is returned without an automatic retry" do
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}
    failure = {:error, {:indeterminate, :write_timeout}}

    {runtime, script} =
      scripted([
        {{:load, @key}, :not_found},
        {{:compare_and_swap, @key, 0, proposed}, failure}
      ])

    assert ^failure = ExRIM.propose(runtime, @key, 1)
    assert Agent.get(script, & &1) == []
  end

  test "an unexpected write response cannot be interpreted as a committed state" do
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}

    {runtime, script} =
      scripted([
        {{:load, @key}, :not_found},
        {{:compare_and_swap, @key, 0, proposed}, {:ok, proposed}}
      ])

    assert {:error, {:invalid_store_response, :compare_and_swap}} =
             ExRIM.propose(runtime, @key, 1)

    assert Agent.get(script, & &1) == []
  end

  defp scripted(responses, max_retries \\ 8, options \\ []) do
    script = start_supervised!({Agent, fn -> responses end}, id: make_ref())

    runtime =
      ExRIM.new([store: {ScriptedStore, script: script}, max_retries: max_retries] ++ options)

    {runtime, script}
  end
end

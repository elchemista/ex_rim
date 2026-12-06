defmodule ExRIM.Conformance do
  @moduledoc "Compares Elixir transitions with the executable finite Lean reference model."

  alias ExRIM.{Command, Slot, Transition}

  @doc "Builds the Lean reference and checks each exported transition."
  @spec run(Path.t(), Path.t()) :: :ok
  def run(lean_root, lake) do
    reference = Path.join(__DIR__, "Reference.lean")

    case System.cmd(lake, ["build", "Rim.Foundation.Countermodels"], cd: lean_root) do
      {_output, 0} -> :ok
      {output, _status} -> raise "Lean reference build failed\n#{output}"
    end

    case System.cmd(lake, ["env", "lean", "--run", reference], cd: lean_root) do
      {output, 0} ->
        cases = String.split(output, "\n", trim: true)
        588 = length(cases)
        Enum.each(cases, &check/1)
        IO.puts("Compared #{length(cases)} transitions with Lean.")

      {output, _status} ->
        raise "Lean reference execution failed\n#{output}"
    end
  end

  defp check(line) do
    [trace, command, expected_reply, left, right] = String.split(line, "\t")
    initial = %{"0" => %Slot{}, "1" => %Slot{}}

    state =
      trace
      |> String.split(";", trim: true)
      |> Enum.reduce(initial, fn encoded, state ->
        {"ok", next_state} = step(state, parse(encoded))
        next_state
      end)

    {reply, next_state} = step(state, parse(command))
    actual = [reply, phase(next_state["0"]), phase(next_state["1"])]

    if actual != [expected_reply, left, right] do
      raise "Transition mismatch for #{inspect(line)}. Elixir returned #{inspect(actual)}."
    end
  end

  defp parse(encoded) do
    [verb, key, episode] = String.split(encoded, ",")
    action = Map.fetch!(%{"propose" => :propose, "confirm" => :confirm, "close" => :close}, verb)
    %Command{action: action, key: key, episode: String.to_integer(episode)}
  end

  defp step(state, %Command{key: key} = command) do
    case Transition.apply(Map.fetch!(state, key), command) do
      {:ok, slot} -> {"ok", Map.put(state, key, slot)}
      {:error, _reason} -> {"rejected", state}
    end
  end

  defp phase(%Slot{phase: phase, generation: generation}), do: "#{phase},#{generation}"
end

case System.argv() do
  [lean_root] -> ExRIM.Conformance.run(lean_root, "lake")
  [lean_root, lake] -> ExRIM.Conformance.run(lean_root, lake)
  _args -> raise "usage: mix run conformance/check.exs LEAN_REPOSITORY [LAKE_EXECUTABLE]"
end

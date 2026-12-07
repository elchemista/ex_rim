defmodule ExRIM.Execution do
  @moduledoc """
  A command and its original runtime and caller context.

  Custom strategies can inspect the command and context and run the request in
  the process they choose. Keep the runtime and command intact so the service's
  admission policy and storage contract apply at execution.
  """

  alias ExRIM.{Command, Slot}

  @enforce_keys [:runtime, :command, :context]
  defstruct [:runtime, :command, :context]

  @type t :: %__MODULE__{runtime: ExRIM.t(), command: Command.t(), context: term()}
  @type result :: {:ok, Slot.t()} | {:error, term()}

  @doc "Commits the original command so the API caller can handle its confirmed result."
  @spec run(t()) :: result()
  def run(%__MODULE__{runtime: runtime, command: command, context: context}) do
    ExRIM.commit(runtime, command, context)
  end
end

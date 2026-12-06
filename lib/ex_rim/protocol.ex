defprotocol ExRIM.Protocol do
  @moduledoc """
  A service policy for admitting valid relationship transitions.

  Implement this protocol for a service's policy struct. The runtime supplies
  the command, current slot, and context. Admission runs after the core
  transition has checked the command and before any write is attempted.

  Implementations must be deterministic and side-effect-free. A revision
  conflict can cause the runtime to call admission again with a fresh slot.
  The caller is responsible for authenticating any identity in the context.
  """

  @doc "Admits the proposed transition or returns the service's rejection reason."
  @spec admit(t(), ExRIM.Command.t(), ExRIM.Slot.t(), term()) :: :ok | {:error, term()}
  def admit(policy, command, current_slot, context)
end

defmodule ExRIM.Protocol.Open do
  @moduledoc "The default policy, which admits every transition allowed by the core."

  defstruct []

  @type t :: %__MODULE__{}
end

defimpl ExRIM.Protocol, for: ExRIM.Protocol.Open do
  @moduledoc "Admits every command that has passed the core transition rules."

  @doc "Accepts a valid core transition without adding a service-specific restriction."
  @spec admit(ExRIM.Protocol.Open.t(), ExRIM.Command.t(), ExRIM.Slot.t(), term()) :: :ok
  def admit(_policy, _command, _current_slot, _context), do: :ok
end

defmodule ExRIM.Event do
  @moduledoc """
  A relationship command acknowledged by the configured store.

  The event carries the canonical command and the slot at its committed
  revision. The application can capture private data in its own callback.
  """

  alias ExRIM.{Command, Slot}

  @enforce_keys [:action, :key, :episode, :slot]
  defstruct [:action, :key, :episode, :slot]

  @type t :: %__MODULE__{
          action: Command.action(),
          key: Command.key(),
          episode: pos_integer(),
          slot: Slot.t()
        }

  @doc "Builds an event from a command and its committed slot."
  @spec from_commit(Command.t(), Slot.t()) :: t()
  def from_commit(%Command{action: action, key: key, episode: episode}, %Slot{} = slot) do
    %__MODULE__{action: action, key: key, episode: episode, slot: slot}
  end

  @doc "Returns the relationship key and revision, scoped to the store namespace."
  @spec id(t()) :: {Command.key(), non_neg_integer()}
  def id(%__MODULE__{key: key, slot: %Slot{revision: revision}}), do: {key, revision}
end

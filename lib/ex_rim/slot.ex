defmodule ExRIM.Slot do
  @moduledoc """
  The state of one relationship key.

  The phase describes the current episode. When the phase is idle, the generation
  records the last episode opened at that key. The revision is the number of
  successful transitions for the key and changes on every commit.
  """

  defstruct phase: :idle, generation: 0, revision: 0

  @type phase :: :idle | :pending | :active
  @type t :: %__MODULE__{
          phase: phase(),
          generation: non_neg_integer(),
          revision: non_neg_integer()
        }

  @doc "Returns the initial slot for a key that has never been used."
  @spec empty() :: t()
  def empty, do: %__MODULE__{}

  @doc "Checks structural invariants of a slot."
  @spec valid?(term()) :: boolean()
  def valid?(%__MODULE__{phase: :idle, generation: 0, revision: 0}), do: true

  def valid?(%__MODULE__{phase: phase, generation: generation, revision: revision})
      when is_integer(generation) and generation > 0 and is_integer(revision) do
    case phase do
      :pending -> valid_closed_revisions?(revision - 1, generation - 1)
      :active -> valid_closed_revisions?(revision - 2, generation - 1)
      :idle -> valid_closed_revisions?(revision, generation)
      _ -> false
    end
  end

  def valid?(_slot), do: false

  # A closed episode used two transitions, or three if it was confirmed.
  defp valid_closed_revisions?(revisions, episodes) do
    revisions >= 2 * episodes and revisions <= 3 * episodes
  end
end

defmodule ExRIM.Failure do
  @moduledoc """
  The context provided to a runtime's failure handler.

  A command error has stage `:command`. An uncertain write has stage
  `:commit_unknown`. A failure after a confirmed commit has stage `:post_commit`
  and carries the committed event. Its reason contains the failed effects.
  """

  alias ExRIM.{Command, Event}

  @enforce_keys [:stage, :command, :reason]
  defstruct [:stage, :command, :reason, :event]

  @type stage :: :command | :commit_unknown | :post_commit

  @type t :: %__MODULE__{
          stage: stage(),
          command: Command.t(),
          reason: term(),
          event: Event.t() | nil
        }
end

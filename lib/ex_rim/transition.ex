defmodule ExRIM.Transition do
  @moduledoc """
  Pure transitions for a relationship episode.

  A proposal opens the next episode at an idle key. Confirmation activates the
  exact pending episode. Closure retires the exact pending or active episode.
  """

  alias ExRIM.{Command, Slot}

  @type error ::
          :invalid_slot
          | :invalid_command
          | :stale_episode
          | :episode_mismatch
          | :already_pending
          | :already_active
          | :not_pending

  @doc "Applies a command to the slot at its key and returns the successor or a rejection."
  @spec apply(Slot.t(), Command.t()) :: {:ok, Slot.t()} | {:error, error()}
  def apply(slot, command) do
    cond do
      not Command.valid?(command) -> {:error, :invalid_command}
      not Slot.valid?(slot) -> {:error, :invalid_slot}
      true -> transition(slot, command)
    end
  end

  defp transition(slot, %Command{action: :propose, episode: episode}) do
    cond do
      episode <= slot.generation -> {:error, :stale_episode}
      slot.phase == :pending -> {:error, :already_pending}
      slot.phase == :active -> {:error, :already_active}
      episode != slot.generation + 1 -> {:error, :episode_mismatch}
      true -> advance(slot, :pending, episode)
    end
  end

  defp transition(slot, %Command{action: action, episode: episode}) do
    cond do
      episode < slot.generation -> {:error, :stale_episode}
      episode > slot.generation -> {:error, :episode_mismatch}
      slot.phase == :idle -> {:error, :stale_episode}
      action == :close -> advance(slot, :idle, episode)
      slot.phase == :pending -> advance(slot, :active, episode)
      true -> {:error, :not_pending}
    end
  end

  defp advance(slot, phase, generation) do
    {:ok, %Slot{phase: phase, generation: generation, revision: slot.revision + 1}}
  end
end

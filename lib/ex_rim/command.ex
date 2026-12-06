defmodule ExRIM.Command do
  @moduledoc """
  A proposal, confirmation, or closure addressed to an episode at a relationship key.

  Keys are nonempty binaries chosen by the caller. Episodes are positive integers
  scoped to a key. The caller supplies the same episode when retrying a command.
  """

  @enforce_keys [:action, :key, :episode]
  defstruct [:action, :key, :episode]

  @type key :: nonempty_binary()
  @type action :: :propose | :confirm | :close
  @type t :: %__MODULE__{action: action(), key: key(), episode: pos_integer()}

  @doc "Checks whether the given term is a well-formed command."
  @spec valid?(term()) :: boolean()
  def valid?(%__MODULE__{action: action, key: key, episode: episode}) do
    action in [:propose, :confirm, :close] and valid_key?(key) and
      is_integer(episode) and episode > 0
  end

  def valid?(_command), do: false

  @doc "Checks whether the given term is a relationship key."
  @spec valid_key?(term()) :: boolean()
  def valid_key?(key), do: is_binary(key) and byte_size(key) > 0
end

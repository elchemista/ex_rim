defprotocol ExRIM.Address do
  @moduledoc """
  Maps an application address to the canonical binary key of a relationship.

  Implementations must return a stable, nonempty binary. Equal keys share
  the same slot and episode sequence. A custom address type should encode
  enough information to distinguish every relationship it can refer to.
  """

  @fallback_to_any true

  @doc "Returns the relationship key for an address."
  @spec key(t()) :: {:ok, ExRIM.Command.key()} | {:error, :invalid_key}
  def key(address)
end

defimpl ExRIM.Address, for: BitString do
  @moduledoc "Resolves nonempty binaries as relationship keys."

  @doc "Returns a binary key or an error for an empty or non-binary bitstring."
  @spec key(bitstring()) :: {:ok, ExRIM.Command.key()} | {:error, :invalid_key}
  def key(address) do
    if ExRIM.Command.valid_key?(address), do: {:ok, address}, else: {:error, :invalid_key}
  end
end

defimpl ExRIM.Address, for: Any do
  @moduledoc "Rejects values that have no specific address implementation."

  @doc "Returns the invalid key error for an unsupported address."
  @spec key(term()) :: {:error, :invalid_key}
  def key(_address), do: {:error, :invalid_key}
end

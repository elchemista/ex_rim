defmodule ExRIM.Publisher do
  @moduledoc """
  Publishes events for commands acknowledged by ExRIM's store.

  Configure a runtime with `publisher: {module, options}`. The publisher is
  called synchronously after a successful commit. Its delivery guarantees
  depend on the adapter.
  """

  @typedoc "A publisher adapter and its options, or nil to disable publishing."
  @type configuration :: {module(), keyword()} | nil

  @doc "Publishes the committed event through the configured adapter."
  @callback publish(ExRIM.Event.t(), keyword()) :: :ok | {:error, term()}
end

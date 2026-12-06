defmodule ExRIM do
  @moduledoc """
  Executes relationship commands against a configured store.

  The pure transition computes a successor from the current revision. The store
  commits it only if that revision still matches. A conflict reloads the slot
  and evaluates the original command again, subject to a bounded retry budget.
  """

  alias ExRIM.{Address, Command, Execution, Protocol, Slot, Strategy, Transition}
  alias ExRIM.Protocol.Open
  alias ExRIM.Strategy.Direct

  @default_max_retries 8
  @enforce_keys [:store, :protocol_impl]
  defstruct [
    :store,
    :protocol_impl,
    protocol: %Open{},
    strategy: %Direct{},
    max_retries: @default_max_retries
  ]

  @opaque t :: %__MODULE__{
            store: {module(), keyword()},
            protocol: Protocol.t(),
            protocol_impl: module(),
            strategy: Strategy.t(),
            max_retries: non_neg_integer()
          }

  @doc """
  Creates a runtime handle for an already configured store.

  Pass the store module and its options as `store: {module, options}`.
  Pass a service policy as `:protocol` to apply its admission rules.
  The default is `%ExRIM.Protocol.Open{}`. Pass an execution strategy as
  `:strategy`. The default is `%ExRIM.Strategy.Direct{}`.

  The optional `:max_retries` counts retries after the first commit attempt
  and defaults to 8. Invalid configuration raises `ArgumentError`.
  """
  @spec new(keyword()) :: t()
  def new(options) when is_list(options) do
    unless Keyword.keyword?(options), do: raise(ArgumentError, "expected runtime options")

    options =
      Keyword.validate!(options, [
        :store,
        protocol: %Open{},
        strategy: %Direct{},
        max_retries: @default_max_retries
      ])

    store = Keyword.get(options, :store)
    protocol = Keyword.fetch!(options, :protocol)
    strategy = Keyword.fetch!(options, :strategy)
    retries = Keyword.fetch!(options, :max_retries)

    validate_store!(store)

    protocol_impl = Protocol.impl_for(protocol)

    unless protocol_impl do
      raise ArgumentError, "expected :protocol to implement ExRIM.Protocol"
    end

    unless Strategy.impl_for(strategy) do
      raise ArgumentError, "expected :strategy to implement ExRIM.Strategy"
    end

    unless is_integer(retries) and retries >= 0 do
      raise ArgumentError, "expected :max_retries to be a nonnegative integer"
    end

    %__MODULE__{
      store: store,
      protocol: protocol,
      protocol_impl: protocol_impl,
      strategy: strategy,
      max_retries: retries
    }
  end

  def new(_options), do: raise(ArgumentError, "expected runtime options")

  @doc "Resolves an application address to its canonical relationship key."
  @spec resolve_key(Address.t()) :: {:ok, Command.key()} | {:error, :invalid_key}
  def resolve_key(address) do
    case Address.key(address) do
      {:ok, key} ->
        if Command.valid_key?(key), do: {:ok, key}, else: {:error, :invalid_key}

      _invalid ->
        {:error, :invalid_key}
    end
  end

  @doc "Fetches the slot for an address. A key that has never been used has an empty slot."
  @spec fetch(t(), Address.t()) :: {:ok, Slot.t()} | {:error, term()}
  def fetch(%__MODULE__{store: {adapter, options}}, address) do
    with {:ok, key} <- resolve_key(address) do
      load(adapter, key, options)
    end
  end

  @doc """
  Attempts one command with a canonical binary key.

  The optional context is passed to the configured service policy. A policy
  rejection returns `{:error, {:protocol_rejected, reason}}`. An invalid policy
  result returns `{:error, :invalid_protocol_response}`.

  The configured strategy executes the command. Core rejections and store
  errors are returned directly. A successful command returns the slot at its
  commit revision. A revision conflict can trigger another attempt inside the
  executor.
  """
  @spec execute(t(), Command.t()) :: Execution.result()
  @spec execute(t(), Command.t(), term()) :: Execution.result()
  def execute(runtime, command, context \\ nil)

  def execute(%__MODULE__{strategy: %Direct{}} = runtime, command, context) do
    execute_direct(runtime, command, context)
  end

  def execute(%__MODULE__{strategy: strategy} = runtime, command, context) do
    if Command.valid?(command) do
      request = %Execution{runtime: runtime, command: command, context: context}
      dispatch_result(Strategy.dispatch(strategy, request))
    else
      {:error, :invalid_command}
    end
  end

  @doc "Runs a command in the caller using the configured admission policy and store."
  @spec execute_direct(t(), Command.t(), term()) :: Execution.result()
  def execute_direct(%__MODULE__{max_retries: retries} = runtime, command, context) do
    if Command.valid?(command) do
      attempt(runtime, command, context, retries)
    else
      {:error, :invalid_command}
    end
  end

  defp dispatch_result({:ok, %Slot{revision: revision} = slot}) when revision > 0 do
    if Slot.valid?(slot) do
      {:ok, slot}
    else
      {:error, {:commit_unknown, :invalid_strategy_response}}
    end
  end

  defp dispatch_result({:error, _reason} = error), do: error
  defp dispatch_result(_invalid), do: {:error, {:commit_unknown, :invalid_strategy_response}}

  @doc "Proposes the given episode at the address of an idle relationship."
  @spec propose(t(), Address.t(), pos_integer()) :: Execution.result()
  @spec propose(t(), Address.t(), pos_integer(), term()) :: Execution.result()
  def propose(runtime, address, episode, context \\ nil) do
    execute_address(runtime, :propose, address, episode, context)
  end

  @doc "Confirms the specified pending episode."
  @spec confirm(t(), Address.t(), pos_integer()) :: Execution.result()
  @spec confirm(t(), Address.t(), pos_integer(), term()) :: Execution.result()
  def confirm(runtime, address, episode, context \\ nil) do
    execute_address(runtime, :confirm, address, episode, context)
  end

  @doc "Closes the specified pending or active episode."
  @spec close(t(), Address.t(), pos_integer()) :: Execution.result()
  @spec close(t(), Address.t(), pos_integer(), term()) :: Execution.result()
  def close(runtime, address, episode, context \\ nil) do
    execute_address(runtime, :close, address, episode, context)
  end

  defp execute_address(runtime, action, address, episode, context) do
    case resolve_key(address) do
      {:ok, key} ->
        execute(runtime, %Command{action: action, key: key, episode: episode}, context)

      {:error, :invalid_key} ->
        {:error, :invalid_command}
    end
  end

  defp validate_store!({adapter, options}) when is_atom(adapter) and is_list(options) do
    unless Keyword.keyword?(options) and Code.ensure_loaded?(adapter) and
             function_exported?(adapter, :load, 2) and
             function_exported?(adapter, :compare_and_swap, 4) do
      raise ArgumentError, "expected :store to be {store_module, keyword_options}"
    end
  end

  defp validate_store!(_store),
    do: raise(ArgumentError, "expected :store to be {store_module, keyword_options}")

  defp load(adapter, key, options) do
    case adapter.load(key, options) do
      {:ok, slot} ->
        if Slot.valid?(slot), do: {:ok, slot}, else: {:error, :invalid_slot}

      :not_found ->
        {:ok, Slot.empty()}

      {:error, _reason} = error ->
        error

      _unexpected ->
        {:error, {:invalid_store_response, :load}}
    end
  end

  defp admit(
         %__MODULE__{protocol: protocol, protocol_impl: implementation},
         command,
         current,
         context
       ) do
    case implementation.admit(protocol, command, current, context) do
      :ok -> :ok
      {:error, reason} -> {:error, {:protocol_rejected, reason}}
      _unexpected -> {:error, :invalid_protocol_response}
    end
  end

  defp attempt(%__MODULE__{store: {adapter, options}} = runtime, command, context, retries) do
    with {:ok, current} <- load(adapter, command.key, options),
         {:ok, next} <- Transition.apply(current, command),
         :ok <- admit(runtime, command, current, context) do
      case adapter.compare_and_swap(command.key, current.revision, next, options) do
        :ok -> {:ok, next}
        :conflict when retries > 0 -> attempt(runtime, command, context, retries - 1)
        :conflict -> {:error, :conflict}
        {:error, _reason} = error -> error
        _unexpected -> {:error, {:invalid_store_response, :compare_and_swap}}
      end
    end
  end
end

defmodule ExRIM do
  @moduledoc """
  Executes relationship commands against a configured store.

  The pure transition computes a successor from the current revision. The store
  commits it only if that revision still matches. A conflict reloads the slot
  and evaluates the original command again, subject to a bounded retry budget.
  """

  alias ExRIM.{
    Address,
    Command,
    Effects,
    Execution,
    FailureHandler,
    Protocol,
    Publisher,
    Slot,
    Strategy,
    Transition
  }

  alias ExRIM.Protocol.Open
  alias ExRIM.Publisher.PhoenixPubSub
  alias ExRIM.Store.ETS
  alias ExRIM.Strategy.Direct

  @default_max_retries 8
  @enforce_keys [:store, :protocol_impl]
  defstruct [
    :store,
    :protocol_impl,
    :publisher,
    :failure_handler,
    protocol: %Open{},
    strategy: %Direct{},
    max_retries: @default_max_retries
  ]

  @opaque t :: %__MODULE__{
            store: {module(), keyword()},
            protocol: Protocol.t(),
            protocol_impl: module(),
            publisher: Publisher.configuration(),
            failure_handler: FailureHandler.configuration(),
            strategy: Strategy.t(),
            max_retries: non_neg_integer()
          }

  @type result :: FailureHandler.result()

  @doc """
  Creates a runtime handle for an existing store.

  Pass the store module and its options as `store: {module, options}`.
  Use `store: {:ets, owner}` to bind to a running local ETS store by its
  registered name or PID. The runtime keeps the table identifier for that
  table lifetime.

  Pass a service policy as `:protocol` to apply its admission rules.
  The default is `%ExRIM.Protocol.Open{}`. Pass an execution strategy as
  `:strategy`. The default is `%ExRIM.Strategy.Direct{}`.

  Use `pubsub: {server, topic}` to publish committed events through an
  existing Phoenix PubSub instance. Use `publisher: {module, options}`
  for explicit publisher settings. Choose one publisher option.

  Configure `:failure_handler` with a module or `{module, options}` to
  handle command and delivery failures. A module alone receives `[]`.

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
        publisher: nil,
        pubsub: nil,
        failure_handler: nil,
        max_retries: @default_max_retries
      ])

    store = Keyword.get(options, :store)
    protocol = Keyword.fetch!(options, :protocol)
    strategy = Keyword.fetch!(options, :strategy)

    publisher =
      configure_publisher!(Keyword.fetch!(options, :publisher), Keyword.fetch!(options, :pubsub))

    failure_handler = FailureHandler.validate!(Keyword.fetch!(options, :failure_handler))
    retries = Keyword.fetch!(options, :max_retries)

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
      store: configure_store!(store),
      protocol: protocol,
      protocol_impl: protocol_impl,
      strategy: strategy,
      publisher: publisher,
      failure_handler: failure_handler,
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

  Pass `on_commit: function` to receive an event after the commit is confirmed.
  The runtime publishes the same event when a publisher is configured.
  Pass `publish: false` to suppress publication for this command. A delivery
  failure returns `{:committed, slot, failures}` by default.
  """
  @spec execute(t(), Command.t()) :: result()
  @spec execute(t(), Command.t(), term()) :: result()
  @spec execute(t(), Command.t(), term(), Effects.options()) :: result()
  def execute(runtime, command, context \\ nil, options \\ [])

  def execute(%__MODULE__{publisher: nil, failure_handler: nil} = runtime, command, context, []) do
    dispatch_command(runtime, command, context)
  end

  def execute(%__MODULE__{} = runtime, command, context, options) do
    with {:ok, effects} <- prepare_effects(runtime, options) do
      finish_execution(runtime, command, effects, dispatch_command(runtime, command, context))
    end
  end

  defp dispatch_command(%__MODULE__{strategy: %Direct{}} = runtime, command, context) do
    commit(runtime, command, context)
  end

  defp dispatch_command(%__MODULE__{strategy: strategy} = runtime, command, context) do
    if Command.valid?(command) do
      request = %Execution{runtime: runtime, command: command, context: context}
      dispatch_result(Strategy.dispatch(strategy, request))
    else
      {:error, :invalid_command}
    end
  end

  @doc "Runs a command and its configured effects in the caller using the admission policy and store."
  @spec execute_direct(t(), Command.t(), term()) :: result()
  @spec execute_direct(t(), Command.t(), term(), Effects.options()) :: result()
  def execute_direct(runtime, command, context, options \\ [])

  def execute_direct(
        %__MODULE__{publisher: nil, failure_handler: nil} = runtime,
        command,
        context,
        []
      ) do
    commit(runtime, command, context)
  end

  def execute_direct(%__MODULE__{} = runtime, command, context, options) do
    with {:ok, effects} <- prepare_effects(runtime, options) do
      finish_execution(runtime, command, effects, commit(runtime, command, context))
    end
  end

  @doc false
  @spec commit(t(), Command.t(), term()) :: Execution.result()
  def commit(%__MODULE__{max_retries: retries} = runtime, command, context) do
    if Command.valid?(command) do
      attempt(runtime, command, context, retries)
    else
      {:error, :invalid_command}
    end
  end

  @doc false
  @spec prepare_effects(t(), Effects.options()) ::
          {:ok, Effects.config()} | {:error, :invalid_effect_options | :publisher_not_configured}
  def prepare_effects(%__MODULE__{publisher: publisher}, options) do
    Effects.prepare(publisher, options)
  end

  @doc false
  @spec finish_execution(t(), term(), Effects.config(), Execution.result()) :: result()
  def finish_execution(
        %__MODULE__{failure_handler: handler},
        %Command{} = command,
        effects,
        result
      ) do
    delivery_result =
      case result do
        {:ok, slot} -> Effects.complete(effects, command, slot)
        {:error, _reason} = error -> error
      end

    FailureHandler.resolve(handler, command, delivery_result)
  end

  def finish_execution(%__MODULE__{}, _command, _effects, {:error, _reason} = error), do: error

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
  @spec propose(t(), Address.t(), pos_integer()) :: result()
  @spec propose(t(), Address.t(), pos_integer(), term()) :: result()
  @spec propose(t(), Address.t(), pos_integer(), term(), Effects.options()) :: result()
  def propose(runtime, address, episode, context \\ nil, options \\ []) do
    execute_address(runtime, :propose, address, episode, context, options)
  end

  @doc "Confirms the specified pending episode."
  @spec confirm(t(), Address.t(), pos_integer()) :: result()
  @spec confirm(t(), Address.t(), pos_integer(), term()) :: result()
  @spec confirm(t(), Address.t(), pos_integer(), term(), Effects.options()) :: result()
  def confirm(runtime, address, episode, context \\ nil, options \\ []) do
    execute_address(runtime, :confirm, address, episode, context, options)
  end

  @doc "Closes the specified pending or active episode."
  @spec close(t(), Address.t(), pos_integer()) :: result()
  @spec close(t(), Address.t(), pos_integer(), term()) :: result()
  @spec close(t(), Address.t(), pos_integer(), term(), Effects.options()) :: result()
  def close(runtime, address, episode, context \\ nil, options \\ []) do
    execute_address(runtime, :close, address, episode, context, options)
  end

  defp execute_address(runtime, action, address, episode, context, options) do
    case resolve_key(address) do
      {:ok, key} ->
        execute(runtime, %Command{action: action, key: key, episode: episode}, context, options)

      {:error, :invalid_key} ->
        {:error, :invalid_command}
    end
  end

  defp configure_store!({:ets, owner}) do
    with {:ok, table} <- ETS.table(owner),
         ^table <- :ets.info(table, :id) do
      {ETS, table: table}
    else
      {:error, reason} ->
        raise ArgumentError, "cannot configure ETS store #{inspect(owner)}: #{inspect(reason)}"

      _unavailable ->
        raise ArgumentError, "expected #{inspect(owner)} to own a live local ETS table"
    end
  end

  defp configure_store!({adapter, options} = store) when is_atom(adapter) and is_list(options) do
    unless Keyword.keyword?(options) and Code.ensure_loaded?(adapter) and
             function_exported?(adapter, :load, 2) and
             function_exported?(adapter, :compare_and_swap, 4) do
      raise ArgumentError, "expected :store to be {store_module, keyword_options}"
    end

    store
  end

  defp configure_store!(_store),
    do: raise(ArgumentError, "expected :store to be {store_module, keyword_options}")

  defp configure_publisher!(publisher, nil), do: validate_publisher!(publisher)

  defp configure_publisher!(nil, {server, topic})
       when is_atom(server) and not is_nil(server) and is_binary(topic) do
    {PhoenixPubSub, server: server, topic: topic}
  end

  defp configure_publisher!(nil, _pubsub),
    do: raise(ArgumentError, "expected :pubsub to be {registered_server, binary_topic}")

  defp configure_publisher!(_publisher, _pubsub),
    do: raise(ArgumentError, "configure either :publisher or :pubsub")

  defp validate_publisher!(nil), do: nil

  defp validate_publisher!({adapter, options} = publisher) when is_atom(adapter) do
    if Keyword.keyword?(options) and Code.ensure_loaded?(adapter) and
         function_exported?(adapter, :publish, 2) do
      publisher
    else
      raise ArgumentError, "expected :publisher to be {publisher_module, keyword_options}"
    end
  end

  defp validate_publisher!(_publisher),
    do: raise(ArgumentError, "expected :publisher to be {publisher_module, keyword_options}")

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

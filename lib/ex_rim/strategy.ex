defprotocol ExRIM.Strategy do
  @moduledoc """
  Executes a validated relationship command in a caller-selected context.

  Implement this protocol for a service's execution configuration. Return an
  error to decline execution or delegate the original request to
  `ExRIM.Execution.run/1` or to another strategy. Use the same key-to-worker
  mapping when a service needs commands for one key to share a mailbox.

  A worker can lose its reply after committing. Propagate uncertain outcomes
  and reconcile with the store before issuing further commands.
  """

  @doc "Dispatches the request and returns its committed slot or an error."
  @spec dispatch(t(), ExRIM.Execution.t()) :: ExRIM.Execution.result()
  def dispatch(strategy, request)
end

defmodule ExRIM.Strategy.Direct do
  @moduledoc "Runs commands in the calling process."
  defstruct []

  @type t :: %__MODULE__{}
end

defmodule ExRIM.Strategy.Actor do
  @moduledoc "Runs each command in its key's on-demand actor in the named pool."
  @enforce_keys [:pool]
  defstruct [:pool]

  @type t :: %__MODULE__{pool: atom()}
end

defmodule ExRIM.Strategy.Partitioned do
  @moduledoc "Routes each key to a worker in a fixed-size named partition pool."
  @enforce_keys [:pool]
  defstruct [:pool]

  @type t :: %__MODULE__{pool: atom()}
end

defimpl ExRIM.Strategy, for: ExRIM.Strategy.Direct do
  @moduledoc "Executes the request directly in the calling process."

  @doc "Runs the request through the core and its configured store."
  @spec dispatch(ExRIM.Strategy.Direct.t(), ExRIM.Execution.t()) :: ExRIM.Execution.result()
  def dispatch(_strategy, request), do: ExRIM.Execution.run(request)
end

defimpl ExRIM.Strategy, for: ExRIM.Strategy.Actor do
  @moduledoc "Routes each request to the actor responsible for its relationship key."

  @doc "Dispatches the request to the on-demand actor for its key."
  @spec dispatch(ExRIM.Strategy.Actor.t(), ExRIM.Execution.t()) :: ExRIM.Execution.result()
  def dispatch(%{pool: pool}, %ExRIM.Execution{} = request) do
    ExRIM.ActorSupervisor.dispatch(pool, request.runtime, request.command, request.context)
  end
end

defimpl ExRIM.Strategy, for: ExRIM.Strategy.Partitioned do
  @moduledoc "Dispatches requests to an existing fixed set of workers by relationship key."

  @doc "Dispatches the request to the worker selected by its key."
  @spec dispatch(ExRIM.Strategy.Partitioned.t(), ExRIM.Execution.t()) :: ExRIM.Execution.result()
  def dispatch(%{pool: pool}, %ExRIM.Execution{} = request) do
    ExRIM.PartitionPool.dispatch(pool, request.runtime, request.command, request.context)
  end
end

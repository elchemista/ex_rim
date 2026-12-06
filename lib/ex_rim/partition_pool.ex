defmodule ExRIM.PartitionPool do
  @moduledoc """
  Supervises a fixed number of command workers for an ExRIM runtime.

  OTP routes a canonical relationship key to one partition's mailbox. The
  workers share the runtime's store, which owns the relationship slots.
  """

  alias ExRIM.{Command, Slot}
  alias ExRIM.PartitionPool.Worker

  @doc """
  Starts a pool under the configured `:name` for `:runtime`.

  Set `:partitions` to choose the number of workers. It defaults to the
  number of schedulers online.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    opts = Keyword.validate!(opts, [:name, :runtime, partitions: System.schedulers_online()])
    name = Keyword.fetch!(opts, :name)
    runtime = Keyword.fetch!(opts, :runtime)
    partitions = Keyword.fetch!(opts, :partitions)

    unless is_atom(name) and name not in [nil, :undefined] do
      raise ArgumentError, "expected :name to be a registered pool name"
    end

    unless match?(%ExRIM{}, runtime) do
      raise ArgumentError, "expected :runtime to be an ExRIM runtime"
    end

    unless is_integer(partitions) and partitions > 0 do
      raise ArgumentError, "expected :partitions to be a positive integer"
    end

    PartitionSupervisor.start_link(
      name: name,
      child_spec: {Worker, runtime},
      partitions: partitions
    )
  end

  @doc "Returns a supervisor child specification keyed by the configured pool name."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: Keyword.fetch!(opts, :name),
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @doc "Executes a command at the partition selected by its relationship key."
  @spec dispatch(atom(), ExRIM.t(), Command.t(), term()) :: {:ok, Slot.t()} | {:error, term()}
  def dispatch(pool, runtime, %Command{key: key} = command, context) do
    case worker(pool, key) do
      {:ok, pid} -> call(pid, {:execute, runtime, command, context})
      {:error, _reason} = error -> error
    end
  end

  defp worker(pool, key) do
    case GenServer.whereis({:via, PartitionSupervisor, {pool, key}}) do
      pid when is_pid(pid) -> {:ok, pid}
      _unavailable -> {:error, :execution_unavailable}
    end
  rescue
    ArgumentError -> {:error, :execution_unavailable}
  catch
    :exit, {:noproc, {PartitionSupervisor, :partitions, _}} -> {:error, :execution_unavailable}
  end

  defp call(pid, request) do
    GenServer.call(pid, request, :infinity)
  catch
    :exit, {:noproc, {GenServer, :call, _}} -> {:error, :execution_unavailable}
    :exit, {reason, {GenServer, :call, _}} -> {:error, {:commit_unknown, reason}}
  end
end

defmodule ExRIM.PartitionPool.Worker do
  @moduledoc "Runs relationship commands for a partition using its configured runtime."

  use GenServer

  @spec child_spec(ExRIM.t()) :: Supervisor.child_spec()

  @doc "Starts a linked worker that accepts requests bound to the given runtime."
  @spec start_link(ExRIM.t()) :: GenServer.on_start()
  def start_link(runtime), do: GenServer.start_link(__MODULE__, runtime)

  @impl GenServer
  def init(runtime), do: {:ok, runtime}

  @impl GenServer
  def handle_call({:execute, runtime, command, context}, _from, runtime) do
    {:reply, ExRIM.execute_direct(runtime, command, context), runtime}
  end

  def handle_call({:execute, _requested_runtime, _command, _context}, _from, runtime) do
    {:reply, {:error, :runtime_mismatch}, runtime}
  end
end

defmodule ExRIM.Actor do
  @moduledoc """
  A GenServer for one relationship key.

  Start actors through `ExRIM.ActorSupervisor.actor/2`. An actor holds the
  runtime and key and dispatches operations through the same store boundary
  as direct runtime calls. Calls wait for the runtime reply and use its
  store's timeout handling. Actors can be stopped between operations.
  """

  use GenServer, restart: :transient

  alias ExRIM.{Command, Slot}

  @type result :: {:ok, Slot.t()} | {:error, term()}

  @spec child_spec({Command.key(), ExRIM.ActorSupervisor.actor_ref()}) :: Supervisor.child_spec()

  @doc "Starts a linked actor for a key at the pool's registry address."
  @spec start_link(ExRIM.t(), {Command.key(), ExRIM.ActorSupervisor.actor_ref()}) ::
          GenServer.on_start()
  def start_link(runtime, {key, name}) do
    GenServer.start_link(__MODULE__, {runtime, key}, name: name)
  end

  @doc "Reads the current slot for this actor's key."
  @spec fetch(GenServer.server()) :: result()
  def fetch(server), do: call(server, :fetch)

  @doc "Executes a command when its runtime and key match those of the actor."
  @spec dispatch(GenServer.server(), ExRIM.t(), Command.t(), term()) :: result()
  def dispatch(server, runtime, %Command{} = command, context) do
    call(server, {:dispatch, runtime, command, context})
  end

  @doc "Proposes an episode at this actor's idle key."
  @spec propose(GenServer.server(), pos_integer()) :: result()
  @spec propose(GenServer.server(), pos_integer(), term()) :: result()
  def propose(server, episode, context \\ nil) do
    call(server, {:command, :propose, episode, context})
  end

  @doc "Confirms the specified pending episode."
  @spec confirm(GenServer.server(), pos_integer()) :: result()
  @spec confirm(GenServer.server(), pos_integer(), term()) :: result()
  def confirm(server, episode, context \\ nil) do
    call(server, {:command, :confirm, episode, context})
  end

  @doc "Closes the specified pending or active episode."
  @spec close(GenServer.server(), pos_integer()) :: result()
  @spec close(GenServer.server(), pos_integer(), term()) :: result()
  def close(server, episode, context \\ nil) do
    call(server, {:command, :close, episode, context})
  end

  @doc """
  Stops the actor and waits for it to exit.

  The store retains the slot and its episode generation. Call
  `ExRIM.ActorSupervisor.actor/2` to activate the same key again.
  """
  @spec stop(GenServer.server()) :: :ok | {:error, term()}
  def stop(server) do
    GenServer.stop(server, :normal, :infinity)
  rescue
    ArgumentError -> {:error, :actor_unavailable}
  catch
    :exit, :noproc -> {:error, :actor_unavailable}
    :exit, {:noproc, _} -> {:error, :actor_unavailable}
    :exit, reason -> {:error, {:actor_stop_failed, reason}}
  end

  @impl GenServer
  def init(state), do: {:ok, state}

  @impl GenServer
  def handle_call(:fetch, _from, {runtime, key} = state) do
    {:reply, ExRIM.fetch(runtime, key), state}
  end

  def handle_call({:command, action, episode, context}, _from, {runtime, key} = state) do
    command = %Command{action: action, key: key, episode: episode}
    {:reply, ExRIM.execute_direct(runtime, command, context), state}
  end

  def handle_call(
        {:dispatch, runtime, %Command{key: key} = command, context},
        _from,
        {runtime, key} = state
      ) do
    {:reply, ExRIM.execute_direct(runtime, command, context), state}
  end

  def handle_call({:dispatch, runtime, %Command{}, _context}, _from, {runtime, _key} = state) do
    {:reply, {:error, :key_mismatch}, state}
  end

  def handle_call({:dispatch, _runtime, %Command{}, _context}, _from, state) do
    {:reply, {:error, :runtime_mismatch}, state}
  end

  defp call(server, request) do
    GenServer.call(server, request, :infinity)
  rescue
    ArgumentError -> {:error, :actor_unavailable}
  catch
    :exit, {reason, {GenServer, :call, _}} -> call_failure(request, reason)
    :exit, reason -> call_failure(request, reason)
  end

  defp call_failure(_request, :noproc), do: {:error, :actor_unavailable}
  defp call_failure(:fetch, reason), do: {:error, {:actor_call_failed, reason}}
  defp call_failure(_write, reason), do: {:error, {:commit_unknown, reason}}
end

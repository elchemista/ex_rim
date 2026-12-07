defmodule ExRIM.Actor do
  @moduledoc """
  A GenServer for one relationship key.

  Start actors through `ExRIM.ActorSupervisor.actor/2`. An actor holds the
  runtime and key and dispatches operations through the same store boundary
  as direct runtime calls. Calls wait for the runtime reply and use its
  store's timeout handling. Actors can be stopped between operations.
  Configured post-commit effects run in the calling process after the
  actor acknowledges the command.
  """

  use GenServer, restart: :transient

  alias ExRIM.{Command, Effects, Slot}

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

  @doc "Proposes an episode at this actor's idle key and runs any configured effects."
  @spec propose(GenServer.server(), pos_integer()) :: ExRIM.result()
  @spec propose(GenServer.server(), pos_integer(), term()) :: ExRIM.result()
  @spec propose(GenServer.server(), pos_integer(), term(), Effects.options()) :: ExRIM.result()
  def propose(server, episode, context \\ nil, options \\ []) do
    command(server, :propose, episode, context, options)
  end

  @doc "Confirms the specified pending episode and runs any configured effects."
  @spec confirm(GenServer.server(), pos_integer()) :: ExRIM.result()
  @spec confirm(GenServer.server(), pos_integer(), term()) :: ExRIM.result()
  @spec confirm(GenServer.server(), pos_integer(), term(), Effects.options()) :: ExRIM.result()
  def confirm(server, episode, context \\ nil, options \\ []) do
    command(server, :confirm, episode, context, options)
  end

  @doc "Closes the specified pending or active episode and runs any configured effects."
  @spec close(GenServer.server(), pos_integer()) :: ExRIM.result()
  @spec close(GenServer.server(), pos_integer(), term()) :: ExRIM.result()
  @spec close(GenServer.server(), pos_integer(), term(), Effects.options()) :: ExRIM.result()
  def close(server, episode, context \\ nil, options \\ []) do
    command(server, :close, episode, context, options)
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

  def handle_call({:command, action, episode, context, options}, _from, {runtime, key} = state) do
    command = %Command{action: action, key: key, episode: episode}

    reply =
      with {:ok, effects} <- ExRIM.prepare_effects(runtime, options) do
        {:finish, runtime, command, effects, ExRIM.commit(runtime, command, context)}
      end

    {:reply, reply, state}
  end

  def handle_call(
        {:dispatch, runtime, %Command{key: key} = command, context},
        _from,
        {runtime, key} = state
      ) do
    {:reply, ExRIM.commit(runtime, command, context), state}
  end

  def handle_call({:dispatch, runtime, %Command{}, _context}, _from, {runtime, _key} = state) do
    {:reply, {:error, :key_mismatch}, state}
  end

  def handle_call({:dispatch, _runtime, %Command{}, _context}, _from, state) do
    {:reply, {:error, :runtime_mismatch}, state}
  end

  defp command(server, action, episode, context, options) do
    with {:finish, runtime, command, effects, result} <-
           call(server, {:command, action, episode, context, options}) do
      ExRIM.finish_execution(runtime, command, effects, result)
    end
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

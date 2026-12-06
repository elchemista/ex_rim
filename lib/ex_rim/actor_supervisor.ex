defmodule ExRIM.ActorSupervisor do
  @moduledoc """
  Supervises a pool of relationship actors for one runtime.

  Each pool has a unique registry and a dynamic supervisor. A key is used
  directly as the registry key. Calls for the same key in a pool converge
  on the same actor. The returned reference continues to address that key
  when the actor is restarted or activated again.
  """

  use Supervisor

  alias ExRIM.{Actor, Command}

  @type actor_ref :: {:via, Registry, {atom(), binary()}}

  @doc """
  Starts a pool with a configured `:name` atom and an ExRIM `:runtime`.

  Choose a fixed application name for each pool. The pool registers its
  registry and dynamic supervisor under names derived from that atom.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    opts = Keyword.validate!(opts, [:name, :runtime])
    name = Keyword.fetch!(opts, :name)
    runtime = Keyword.fetch!(opts, :runtime)

    unless is_atom(name) and name not in [nil, :undefined] do
      raise ArgumentError, "expected :name to be a registered pool name"
    end

    unless match?(%ExRIM{}, runtime) do
      raise ArgumentError, "expected :runtime to be an ExRIM runtime"
    end

    Supervisor.start_link(__MODULE__, {name, runtime}, name: name)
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

  @doc """
  Finds or starts the actor addressed by `address` in the named pool.

  The address is resolved to the same canonical key used by direct runtime
  calls. Use the returned reference with `ExRIM.Actor`.
  """
  @spec actor(atom(), ExRIM.Address.t()) :: {:ok, actor_ref()} | {:error, term()}
  def actor(pool, address) when is_atom(pool) do
    with {:ok, key} <- ExRIM.resolve_key(address) do
      if Process.whereis(pool) do
        activate(pool, key)
      else
        {:error, :actor_pool_unavailable}
      end
    end
  end

  def actor(_pool, _address), do: {:error, :invalid_actor_pool}

  @doc "Activates the actor for the command key and executes the command in its mailbox."
  @spec dispatch(atom(), ExRIM.t(), Command.t(), term()) :: Actor.result()
  def dispatch(pool, runtime, %Command{key: key} = command, context) do
    with {:ok, actor} <- actor(pool, key) do
      Actor.dispatch(actor, runtime, command, context)
    end
  end

  @impl Supervisor
  def init({name, runtime}) do
    children = [
      {Registry, keys: :unique, name: registry(name)},
      {DynamicSupervisor, strategy: :one_for_one, name: actors(name), extra_arguments: [runtime]}
    ]

    Supervisor.init(children, strategy: :rest_for_one)
  end

  defp registry(pool), do: Module.concat(pool, Registry)
  defp actors(pool), do: Module.concat(pool, Actors)

  defp activate(pool, key) do
    ref = {:via, Registry, {registry(pool), key}}

    case GenServer.whereis(ref) do
      pid when is_pid(pid) -> {:ok, ref}
      nil -> start_actor(pool, key, ref)
    end
  rescue
    ArgumentError -> {:error, :actor_pool_unavailable}
  catch
    :exit, {:noproc, _} -> {:error, :actor_pool_unavailable}
    :exit, reason -> {:error, {:actor_activation_failed, reason}}
  end

  defp start_actor(pool, key, ref) do
    case DynamicSupervisor.start_child(actors(pool), {Actor, {key, ref}}) do
      {:ok, _pid} -> {:ok, ref}
      {:error, {:already_started, _pid}} -> {:ok, ref}
      {:error, reason} -> {:error, {:actor_activation_failed, reason}}
    end
  end
end

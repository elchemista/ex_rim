defmodule ExRIM.EffectsTest do
  @moduledoc "Checks post-commit callbacks, publication, and failure handling across strategies."

  use ExUnit.Case, async: true

  alias ExRIM.{Actor, ActorSupervisor, Command, Event, Failure, PartitionPool, Slot}
  alias ExRIM.Publisher.PhoenixPubSub
  alias ExRIM.Store.ETS
  alias ExRIM.Strategy

  @key "relationships/alice-bob"
  @topic "relationships"
  @pubsub __MODULE__.PubSub
  @actor_pool __MODULE__.ActorPool
  @partition_pool __MODULE__.PartitionPool

  defmodule PubSubDriver do
    @moduledoc "Delivers Phoenix-style broadcasts to the registered test process."

    @doc "Records the topic and message in the test process mailbox."
    @spec broadcast(atom(), binary(), term()) :: :ok
    def broadcast(server, topic, message) do
      send(server, {:broadcast, {topic, message}})
      :ok
    end
  end

  defmodule MailboxPublisher do
    @moduledoc "Records each publication and returns a configurable outcome."

    @behaviour ExRIM.Publisher

    @impl true
    @doc "Sends the committed event to the test process."
    @spec publish(Event.t(), keyword()) :: :ok | {:error, term()}
    def publish(event, opts) do
      send(Keyword.fetch!(opts, :receiver), {:published, event})
      Keyword.get(opts, :result, :ok)
    end
  end

  defmodule ErrorHandler do
    @moduledoc "Records each failure and follows the configured disposition."

    @behaviour ExRIM.FailureHandler

    @impl true
    @doc "Sends the structured failure to the test process."
    @spec handle_failure(Failure.t(), keyword()) :: :propagate | :handled | {:propagate, term()}
    def handle_failure(failure, opts) do
      send(Keyword.fetch!(opts, :receiver), {:failure, failure})
      Keyword.fetch!(opts, :decision)
    end
  end

  defmodule ScriptedStore do
    @moduledoc "Matches store operations against a test script."

    @behaviour ExRIM.Store

    @impl true
    @doc "Returns the scripted response for the given lookup."
    @spec load(ExRIM.Store.key(), ExRIM.Store.options()) :: ExRIM.Store.load_result()
    def load(key, opts), do: next(opts, {:load, key})

    @impl true
    @doc "Returns the scripted response for the given write."
    @spec compare_and_swap(ExRIM.Store.key(), non_neg_integer(), Slot.t(), ExRIM.Store.options()) ::
            ExRIM.Store.write_result()
    def compare_and_swap(key, expected, slot, opts) do
      next(opts, {:write, key, expected, slot})
    end

    defp next(opts, operation) do
      Agent.get_and_update(Keyword.fetch!(opts, :agent), fn
        [{^operation, response} | rest] -> {response, rest}
        rest -> {{:error, {:unexpected_operation, operation}}, rest}
      end)
    end
  end

  setup do
    owner = start_supervised!(ETS)
    assert {:ok, table} = ETS.table(owner)
    %{store: {ETS, table: table}}
  end

  test "publishes the canonical event after commit and allows per-action suppression", %{
    store: store
  } do
    Process.register(self(), @pubsub)

    runtime =
      ExRIM.new(
        store: store,
        publisher: {PhoenixPubSub, server: @pubsub, topic: @topic, driver: PubSubDriver}
      )

    assert {:ok, pending} = ExRIM.propose(runtime, @key, 1)

    assert_received {:broadcast,
                     {@topic,
                      {:ex_rim, %Event{action: :propose, key: @key, episode: 1, slot: ^pending}}}}

    receiver = self()

    callback = fn event ->
      send(receiver, {:callback, {event, ExRIM.fetch(runtime, event.key)}})
    end

    assert {:ok, %Slot{phase: :active, revision: 2} = slot} =
             ExRIM.confirm(runtime, @key, 1, %{actor: "bob"}, on_commit: callback)

    assert_received {kind, _payload} = first when kind in [:callback, :broadcast]

    assert {:callback, {%Event{action: :confirm, slot: ^slot}, {:ok, ^slot}}} = first

    assert_received {:broadcast,
                     {@topic,
                      {:ex_rim, %Event{action: :confirm, key: @key, episode: 1, slot: ^slot}}}}

    assert {:ok, %Slot{phase: :idle, revision: 3} = closed} =
             ExRIM.close(runtime, @key, 1, nil, on_commit: callback, publish: false)

    assert_received {:callback, {%Event{action: :close, slot: ^closed}, {:ok, ^closed}}}
    refute_received {:broadcast, _}
  end

  test "validates requested effects before writing and supports a callback without a publisher",
       %{store: store} do
    runtime = ExRIM.new(store: store)
    command = %Command{action: :propose, key: @key, episode: 1}

    assert {:error, :invalid_effect_options} =
             ExRIM.execute(runtime, command, nil, on_commit: fn -> :ok end)

    assert {:error, :publisher_not_configured} =
             ExRIM.execute(runtime, command, nil, publish: true)

    assert {:ok, %Slot{revision: 0}} = ExRIM.fetch(runtime, @key)

    assert {:ok, slot} = ExRIM.execute(runtime, command, nil, on_commit: callback(self()))
    assert_received {:callback, %Event{action: :propose, slot: ^slot}}
  end

  test "a confirmation without command options uses the configured publisher", %{store: store} do
    runtime = ExRIM.new(store: store, publisher: publisher(self()))

    assert {:ok, _pending} = ExRIM.propose(runtime, @key, 1, nil, publish: false)

    assert {:ok, %Slot{phase: :active, generation: 1, revision: 2} = slot} =
             ExRIM.confirm(runtime, @key, 1)

    assert_received {:published, %Event{action: :confirm, key: @key, episode: 1, slot: ^slot}}
    refute_received {:published, _}
    assert {:ok, ^slot} = ExRIM.fetch(runtime, @key)
  end

  test "reports both effect failures while preserving the committed slot", %{store: store} do
    runtime =
      ExRIM.new(
        store: store,
        publisher: {MailboxPublisher, receiver: self(), result: {:error, :offline}}
      )

    assert {:committed, %Slot{phase: :pending, revision: 1} = slot,
            [
              on_commit: {:exception, %RuntimeError{message: "failed callback"}},
              publish: :offline
            ]} =
             ExRIM.propose(runtime, @key, 1, nil,
               on_commit: fn _event -> raise "failed callback" end
             )

    assert_received {:published, %Event{action: :propose, slot: ^slot}}
    assert {:ok, ^slot} = ExRIM.fetch(runtime, @key)
  end

  test "a handler can handle a delivery failure while command errors remain errors", %{
    store: store
  } do
    runtime = ExRIM.new(store: store, failure_handler: error_handler(self(), :handled))

    assert {:ok, slot} =
             ExRIM.propose(runtime, @key, 1, nil, on_commit: fn _event -> {:error, :offline} end)

    assert_received {:failure,
                     %Failure{
                       stage: :post_commit,
                       command: %Command{action: :propose, key: @key},
                       reason: [on_commit: :offline],
                       event: %Event{slot: ^slot}
                     }}

    assert {:ok, _slot} = ExRIM.close(runtime, @key, 1)

    assert {:error, :stale_episode} =
             ExRIM.confirm(runtime, @key, 1, nil, on_commit: callback(self()))

    assert_received {:failure,
                     %Failure{
                       stage: :command,
                       command: %Command{action: :confirm, key: @key},
                       reason: :stale_episode,
                       event: nil
                     }}

    refute_received {:callback, _}
  end

  test "an uncertain commit retains its category and skips delivery" do
    proposed = %Slot{phase: :pending, generation: 1, revision: 1}
    reason = {:commit_unknown, :timeout}

    script = [
      {{:load, @key}, :not_found},
      {{:write, @key, 0, proposed}, {:error, reason}}
    ]

    {runtime, agent} =
      scripted(script,
        publisher: publisher(self()),
        failure_handler: error_handler(self(), {:propagate, :unconfirmed})
      )

    assert {:error, {:commit_unknown, :unconfirmed}} =
             ExRIM.propose(runtime, @key, 1, nil, on_commit: callback(self()))

    assert_received {:failure,
                     %Failure{
                       stage: :commit_unknown,
                       command: %Command{action: :propose, key: @key},
                       reason: :timeout,
                       event: nil
                     }}

    refute_received {:callback, _}
    refute_received {:published, _}
    assert Agent.get(agent, & &1) == []
  end

  test "dispatches one event after a compare-and-swap retry succeeds" do
    pending = %Slot{phase: :pending, generation: 1, revision: 1}
    active = %Slot{phase: :active, generation: 1, revision: 2}
    first_close = %Slot{phase: :idle, generation: 1, revision: 2}
    committed = %Slot{phase: :idle, generation: 1, revision: 3}

    {runtime, agent} =
      scripted(
        [
          {{:load, @key}, {:ok, pending}},
          {{:write, @key, 1, first_close}, :conflict},
          {{:load, @key}, {:ok, active}},
          {{:write, @key, 2, committed}, :ok}
        ],
        publisher: publisher(self())
      )

    assert {:ok, ^committed} = ExRIM.close(runtime, @key, 1, nil, on_commit: callback(self()))
    assert_received {:callback, %Event{action: :close, slot: ^committed} = event}
    assert_received {:published, ^event}
    refute_received {:callback, _}
    refute_received {:published, _}
    assert Agent.get(agent, & &1) == []
  end

  for strategy <- [
        %Strategy.Actor{pool: @actor_pool},
        %Strategy.Partitioned{pool: @partition_pool}
      ] do
    test "#{inspect(strategy.__struct__)} dispatches the committed event once", %{store: store} do
      strategy = unquote(Macro.escape(strategy))
      runtime = ExRIM.new(store: store, strategy: strategy, publisher: publisher(self()))
      start_executor(strategy, runtime)

      assert {:ok, slot} = ExRIM.propose(runtime, @key, 1, nil, on_commit: callback(self()))
      assert_received {:callback, %Event{key: @key, slot: ^slot} = event}
      assert_received {:published, ^event}
      refute_received {:callback, _}
      refute_received {:published, _}
    end
  end

  test "manual actor commands support per-action effects", %{store: store} do
    runtime = ExRIM.new(store: store, publisher: publisher(self()))
    start_executor(%Strategy.Actor{pool: @actor_pool}, runtime)
    assert {:ok, actor} = ActorSupervisor.actor(@actor_pool, @key)

    receiver = self()

    callback = fn event ->
      send(receiver, {:callback, event, Actor.fetch(actor), self()})
    end

    assert {:ok, slot} = Actor.propose(actor, 1, nil, on_commit: callback, publish: false)

    assert_received {:callback, %Event{action: :propose, key: @key, slot: ^slot}, {:ok, ^slot},
                     ^receiver}

    refute_received {:published, _}

    assert {:ok, confirmed} = Actor.confirm(actor, 1)
    assert_received {:published, %Event{action: :confirm, key: @key, slot: ^confirmed}}
  end

  defp callback(receiver), do: &send(receiver, {:callback, &1})
  defp publisher(receiver), do: {MailboxPublisher, receiver: receiver}

  defp error_handler(receiver, decision),
    do: {ErrorHandler, receiver: receiver, decision: decision}

  defp scripted(script, opts) do
    agent = start_supervised!({Agent, fn -> script end})
    {ExRIM.new([store: {ScriptedStore, agent: agent}] ++ opts), agent}
  end

  defp start_executor(%Strategy.Actor{pool: pool}, runtime) do
    start_supervised!({ActorSupervisor, name: pool, runtime: runtime})
  end

  defp start_executor(%Strategy.Partitioned{pool: pool}, runtime) do
    start_supervised!({PartitionPool, name: pool, runtime: runtime, partitions: 2})
  end
end

defmodule ExRIM.RuntimeOptionsTest do
  @moduledoc "Checks that runtime shorthands preserve the explicit configuration and ETS lifetime."

  use ExUnit.Case, async: true

  alias ExRIM.{Command, Failure, Slot}
  alias ExRIM.Publisher.PhoenixPubSub
  alias ExRIM.Store.ETS

  @owner_name __MODULE__.Owner
  @pubsub __MODULE__.PubSub
  @topic "relationships:friendship"
  @key "friendship/alice-bob"

  defmodule FailureHandler do
    @moduledoc "Records failures in the calling test process."

    @behaviour ExRIM.FailureHandler

    @impl true
    @doc "Records the failed command and propagates the original result."
    @spec handle_failure(Failure.t(), keyword()) :: :propagate
    def handle_failure(failure, options) do
      send(self(), {:failure, failure, options})
      :propagate
    end
  end

  test "short options match manual configuration and use the registered store" do
    owner = start_supervised!({ETS, name: @owner_name})
    assert {:ok, table} = ETS.table(owner)

    runtime =
      ExRIM.new(
        store: {:ets, @owner_name},
        pubsub: {@pubsub, @topic},
        failure_handler: FailureHandler
      )

    explicit =
      ExRIM.new(
        store: {ETS, table: table},
        publisher: {PhoenixPubSub, server: @pubsub, topic: @topic},
        failure_handler: {FailureHandler, []}
      )

    assert runtime == explicit

    assert {:ok, %Slot{phase: :pending, generation: 1} = slot} =
             ExRIM.propose(runtime, @key, 1, nil, publish: false)

    assert {:ok, ^slot} = ExRIM.fetch(explicit, @key)
    assert {:error, :episode_mismatch} = ExRIM.confirm(runtime, @key, 2)

    assert_received {:failure,
                     %Failure{
                       stage: :command,
                       command: %Command{action: :confirm, key: @key},
                       reason: :episode_mismatch
                     }, []}
  end

  test "a runtime bound by name cannot reach the replacement ETS owner" do
    owner = start_supervised!({ETS, name: @owner_name})
    old_runtime = ExRIM.new(store: {:ets, @owner_name})
    assert old_runtime == ExRIM.new(store: {:ets, owner})
    assert {:ok, _pending} = ExRIM.propose(old_runtime, @key, 1)

    stop_supervised!(@owner_name)
    start_supervised!({ETS, name: @owner_name})
    fresh_runtime = ExRIM.new(store: {:ets, @owner_name})

    assert {:error, :store_unavailable} = ExRIM.fetch(old_runtime, @key)
    assert {:error, :store_unavailable} = ExRIM.propose(old_runtime, @key, 1)

    assert {:ok, %Slot{phase: :idle, generation: 0, revision: 0}} =
             ExRIM.fetch(fresh_runtime, @key)
  end

  test "a PubSub shorthand conflicts with a configured publisher" do
    owner = start_supervised!(ETS)

    assert_raise ArgumentError, ~r/publisher.*pubsub|pubsub.*publisher/, fn ->
      ExRIM.new(
        store: {:ets, owner},
        pubsub: {@pubsub, @topic},
        publisher: {PhoenixPubSub, server: @pubsub, topic: @topic}
      )
    end
  end

  test "runtime creation reports an unavailable or invalid ETS owner" do
    for owner <- [__MODULE__.MissingOwner, "not-a-process-name"] do
      assert_raise ArgumentError, ~r/ETS|:ets/, fn ->
        ExRIM.new(store: {:ets, owner})
      end
    end
  end

  test "runtime creation validates the PubSub server and topic" do
    owner = start_supervised!(ETS)

    for pubsub <- [{nil, @topic}, {@pubsub, :not_a_topic}, :not_a_tuple] do
      assert_raise ArgumentError, ~r/pubsub/, fn ->
        ExRIM.new(store: {:ets, owner}, pubsub: pubsub)
      end
    end
  end
end

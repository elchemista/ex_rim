defmodule ExRIM.Publisher.PhoenixPubSub do
  @moduledoc """
  Broadcasts committed events using Phoenix PubSub supplied by the host.

  Configure the atom registered as `:server` and the binary PubSub `:topic`.
  The `:driver` option defaults to `Phoenix.PubSub`. Subscribers receive
  `{:ex_rim, event}`.
  """

  @behaviour ExRIM.Publisher

  @doc "Broadcasts the committed event on the configured PubSub topic."
  @spec publish(ExRIM.Event.t(), keyword()) :: :ok | {:error, term()}
  @impl ExRIM.Publisher
  def publish(%ExRIM.Event{} = event, opts) do
    server = Keyword.get(opts, :server)
    topic = Keyword.get(opts, :topic)
    driver = Keyword.get(opts, :driver, Phoenix.PubSub)

    cond do
      not is_atom(server) or is_nil(server) ->
        {:error, :invalid_pubsub_server}

      not is_binary(topic) ->
        {:error, :invalid_pubsub_topic}

      not pubsub_driver?(driver) ->
        {:error, :pubsub_unavailable}

      true ->
        driver.broadcast(server, topic, {:ex_rim, event})
    end
  end

  defp pubsub_driver?(driver) do
    is_atom(driver) and Code.ensure_loaded?(driver) and function_exported?(driver, :broadcast, 3)
  end
end

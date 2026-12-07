defmodule ExRIM.Effects do
  @moduledoc """
  Validates and executes a command's post-commit effects.

  Effects run only after the store acknowledges the command. A callback runs
  before publication. Each effect is attempted even when the other fails.
  """

  alias ExRIM.{Command, Event, Publisher, Slot}

  @typedoc "A function called with the committed event."
  @type callback :: (Event.t() -> term())

  @typedoc "Options for the callback and publication of a single command."
  @type options :: [on_commit: callback() | nil, publish: boolean()]

  @typedoc "Validated effects for a single command."
  @opaque config :: {callback() | nil, Publisher.configuration()}

  @typedoc "An effect name and the reason it failed."
  @type failure :: {:on_commit | :publish, term()}

  @typedoc "The committed slot, with failures when any requested effect failed."
  @type result :: {:ok, Slot.t()} | {:committed, Slot.t(), [failure(), ...]}

  @doc "Validates command options and selects the configured effects before commit."
  @spec prepare(Publisher.configuration(), options()) ::
          {:ok, config()} | {:error, :invalid_effect_options | :publisher_not_configured}
  def prepare(publisher, []), do: {:ok, {nil, publisher}}

  def prepare(publisher, options) do
    with true <- Keyword.keyword?(options),
         {:ok, options} <-
           Keyword.validate(options, on_commit: nil, publish: not is_nil(publisher)) do
      configure(options[:on_commit], options[:publish], publisher)
    else
      _invalid -> {:error, :invalid_effect_options}
    end
  end

  @doc """
  Runs the selected effects for a command that the store acknowledged.

  A callback returning `{:error, reason}` reports a failure. Other normal
  callback returns count as success. Raises, throws, and ordinary exits are
  reported as failures for the corresponding effect.
  """
  @spec complete(config(), Command.t(), Slot.t()) :: result()
  def complete({nil, nil}, _command, slot), do: {:ok, slot}

  def complete({callback, publisher}, command, slot) do
    event = Event.from_commit(command, slot)

    failures =
      [on_commit: run_callback(callback, event), publish: run_publisher(publisher, event)]
      |> Enum.flat_map(fn
        {_effect, :ok} -> []
        {effect, {:error, reason}} -> [{effect, reason}]
      end)

    case failures do
      [] -> {:ok, slot}
      _failures -> {:committed, slot, failures}
    end
  end

  defp configure(callback, publish?, publisher)
       when (is_nil(callback) or is_function(callback, 1)) and is_boolean(publish?) do
    case {publish?, publisher} do
      {true, nil} -> {:error, :publisher_not_configured}
      {true, publisher} -> {:ok, {callback, publisher}}
      {false, _publisher} -> {:ok, {callback, nil}}
    end
  end

  defp configure(_callback, _publish, _publisher), do: {:error, :invalid_effect_options}

  defp run_callback(nil, _event), do: :ok

  defp run_callback(callback, event) do
    case invoke(fn -> callback.(event) end) do
      {:error, _reason} = error -> error
      _normal_return -> :ok
    end
  end

  defp run_publisher(nil, _event), do: :ok

  defp run_publisher({module, opts}, event) do
    case invoke(fn -> module.publish(event, opts) end) do
      :ok -> :ok
      {:error, _reason} = error -> error
      _invalid -> {:error, :invalid_publisher_return}
    end
  end

  defp invoke(function) do
    function.()
  rescue
    exception -> {:error, {:exception, exception}}
  catch
    kind, reason -> {:error, {kind, reason}}
  end
end

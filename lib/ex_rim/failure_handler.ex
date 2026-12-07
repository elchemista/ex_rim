defmodule ExRIM.FailureHandler do
  @moduledoc """
  Application policy for reporting command failures and recovering effects.

  Configure a runtime with `failure_handler: MyHandler` or
  `failure_handler: {MyHandler, options}`. The handler
  receives the failed command and its stage. Post-commit failures also carry
  the committed event, which the handler can use to recover individual effects.

  A handler can preserve the original result, acknowledge a recovered effect,
  or add an application-specific reason. An uncertain commit stays uncertain.
  """

  alias ExRIM.{Command, Event, Failure, Slot}

  @type configuration :: nil | {module(), keyword()}
  @type result :: {:ok, Slot.t()} | {:error, term()} | {:committed, Slot.t(), keyword()}
  @type decision :: :propagate | :handled | {:propagate, term()}

  @doc """
  Chooses how to report a failure.

  Return `:propagate` to keep the result. Return `:handled` to acknowledge
  recovered post-commit effects and return `{:ok, slot}`. For other stages
  `:handled` preserves the failure.

  Return `{:propagate, reason}` to supply a new command error reason. For an
  uncertain commit, the new reason stays inside `{:commit_unknown, reason}`.
  For post-commit failures, it is added under `:failure_handler` alongside
  the original effect failures.
  """
  @callback handle_failure(Failure.t(), keyword()) :: decision()

  @doc "Validates a runtime's optional failure handler configuration."
  @spec validate!(term()) :: configuration()
  def validate!(nil), do: nil
  def validate!(handler) when is_atom(handler), do: validate!({handler, []})

  def validate!({handler, options} = configuration) when is_atom(handler) do
    unless Keyword.keyword?(options) and Code.ensure_loaded?(handler) and
             function_exported?(handler, :handle_failure, 2) do
      invalid_configuration!()
    end

    configuration
  end

  def validate!(_other), do: invalid_configuration!()

  defp invalid_configuration! do
    raise ArgumentError,
          "expected :failure_handler to be a handler module or {handler_module, keyword_options}"
  end

  @doc """
  Applies the configured policy to a result after the command finishes.

  Successful commands return immediately. If a handler raises, throws, exits
  or returns an unsupported decision, the original failure is preserved.
  """
  @spec resolve(configuration(), Command.t(), result()) :: result()
  def resolve(nil, _command, result), do: result
  def resolve(_configuration, _command, {:ok, _slot} = result), do: result

  def resolve({handler, options}, command, result) do
    failure = failure(command, result)
    decision = invoke(handler, failure, options)
    apply_decision(decision, failure.stage, result)
  end

  defp failure(command, {:error, {:commit_unknown, reason}}) do
    %Failure{stage: :commit_unknown, command: command, reason: reason}
  end

  defp failure(command, {:error, {:invalid_store_response, :compare_and_swap} = reason}) do
    %Failure{stage: :commit_unknown, command: command, reason: reason}
  end

  defp failure(command, {:error, reason}) do
    %Failure{stage: :command, command: command, reason: reason}
  end

  defp failure(command, {:committed, slot, reasons}) do
    %Failure{
      stage: :post_commit,
      command: command,
      reason: reasons,
      event: Event.from_commit(command, slot)
    }
  end

  defp invoke(handler, failure, options) do
    handler.handle_failure(failure, options)
  rescue
    _exception -> :propagate
  catch
    _kind, _reason -> :propagate
  end

  defp apply_decision(:handled, :post_commit, {:committed, slot, _reasons}), do: {:ok, slot}

  defp apply_decision({:propagate, reason}, :command, {:error, _original}), do: {:error, reason}

  defp apply_decision({:propagate, reason}, :commit_unknown, {:error, _original}) do
    {:error, {:commit_unknown, reason}}
  end

  defp apply_decision({:propagate, reason}, :post_commit, {:committed, slot, reasons}) do
    {:committed, slot, reasons ++ [failure_handler: reason]}
  end

  defp apply_decision(_decision, _stage, result), do: result
end

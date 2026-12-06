defmodule ExRIM.APIMetadataTest do
  @moduledoc "Keeps the published API documented and its public functions typed."

  use ExUnit.Case, async: true

  test "published modules and functions have documentation and typespecs" do
    modules = Application.spec(:ex_rim, :modules)
    assert is_list(modules) and modules != []

    Enum.each(modules, &check_module/1)
  end

  defp check_module(module) do
    assert {:docs_v1, _, _, _, %{"en" => description}, _, docs} = Code.fetch_docs(module),
           "missing @moduledoc on #{inspect(module)}"

    assert description != "", "empty @moduledoc on #{inspect(module)}"

    specs =
      case Code.Typespec.fetch_specs(module) do
        {:ok, entries} -> Map.new(entries)
        :error -> %{}
      end

    Enum.each(docs, &check_entry(&1, module, specs))
  end

  defp check_entry({{:function, _, _}, _, _, :hidden, _}, _module, _specs), do: :ok

  defp check_entry({{:function, name, arity}, _, _, doc, metadata}, module, specs) do
    assert %{"en" => description} = doc, "missing @doc on #{inspect(module)}.#{name}/#{arity}"
    assert description != "", "empty @doc on #{inspect(module)}.#{name}/#{arity}"

    first_arity = arity - Map.get(metadata, :defaults, 0)

    Enum.each(first_arity..arity, fn exposed_arity ->
      assert Map.has_key?(specs, {name, exposed_arity}),
             "missing @spec on #{inspect(module)}.#{name}/#{exposed_arity}"
    end)
  end

  defp check_entry(_entry, _module, _specs), do: :ok
end

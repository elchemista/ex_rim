defmodule ExRIM.MixProject do
  @moduledoc "Build, quality tools, and package metadata for ExRIM."

  use Mix.Project

  @doc "Returns the Mix configuration for ExRIM."
  @spec project() :: keyword()
  def project do
    [
      app: :ex_rim,
      version: "0.1.0",
      elixir: "~> 1.19",
      name: "ExRIM",
      consolidate_protocols: Mix.env() != :test,
      description: "An Elixir implementation of the Relational Interaction Model.",
      package: [
        licenses: ["Apache-2.0"],
        links: %{"Source" => "https://github.com/elchemista/ex_rim"},
        files:
          ~w(lib priv bench conformance docs .formatter.exs mix.exs README.md CHANGELOG.md LICENSE)
      ],
      deps: deps()
    ]
  end

  defp deps do
    [
      {:benchee, "~> 1.5", only: :dev, runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: :dev, runtime: false}
    ]
  end
end

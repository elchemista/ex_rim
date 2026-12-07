# Changelog

## 0.1.0

- Implement proposal, confirmation, and closure as pure episode transitions.
- Keep each relationship's generation across closure so stale commands cannot affect a later episode.
- Add an atomic compare-and-swap store behavior with in-memory and local disk adapters.
- Run concurrent slot reads and revision updates directly on ETS. Offer opt-in compression, bound distinct keys by default, and expose capacity statistics.
- Activate supervised OTP actors by relationship key.
- Plug in execution strategies and choose direct, per-key actor, or fixed partition execution.
- Add a PostgreSQL compare-and-swap store and consistent local DETS checkpoints.
- Add per-command post-commit callbacks, Phoenix PubSub publication, and configurable failure handling for all stores.
- Configure an existing ETS owner, Phoenix PubSub topic, and failure handler with shorthand runtime options.
- Extend relationship addresses and service admission rules with Elixir protocols.
- Check the transitions against the finite Lean reference model.
- Check API documentation and typespec coverage, run Credo and Dialyzer, and measure latency, allocations, reductions, and retained ETS memory.

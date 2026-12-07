# Storage and concurrency

An `ExRIM` handle pairs a store module with options. The application starts and supervises the store. Multiple handles can share a store and operate on the same keys.

| Adapter | Lifetime and write boundary |
| --- | --- |
| `ExRIM.Store.ETS` | Bounded volatile state on one BEAM. Callers perform reads and replacements directly on one table. |
| `ExRIM.Store.Memory` | Volatile state in one process. Its mailbox serializes reads and writes. |
| `ExRIM.Store.DETS` | Durable state on one local disk. A single owner serializes writes and synchronizes them before reporting success. |
| `ExRIM.Store.Postgres` | Shared durable state. The database atomically inserts new slots or updates rows at the expected revision. |

## Concurrent in-memory store

Supervise `{ExRIM.Store.ETS, name: MyApp.RelationshipStore, max_keys: 20_000}`. Once the owner has started, construct a runtime and share it among workers. `ExRIM.new/1` resolves the owner to its table once.

```elixir
runtime = ExRIM.new(store: {:ets, MyApp.RelationshipStore})
```

For explicit control of the lookup result, use `ExRIM.Store.ETS.table/1` and pass the table as `store: {ExRIM.Store.ETS, table: table}`.

The owner manages the table lifetime. Reads and replacements of existing slots execute in the caller, including when the owner mailbox is busy. Replacements match one key and one revision and use `:ets.select_replace/2`. In bounded mode, the owner serializes the first write for each new key to enforce the exact capacity. Set `max_keys: :infinity` to opt into direct first inserts as well. For a read-heavy workload, measure the effect of starting the owner with `read_concurrency: true`. [ETS concurrency and atomic replacement](https://www.erlang.org/doc/apps/stdlib/ets.html#select_replace/2)

The default limit is 100,000 keys. A closed slot still counts toward the limit because it holds the generation that rejects delayed commands. At capacity, a new key returns `{:error, :capacity_exceeded}`. Existing keys can continue their lifecycles. Inspect the key count, configured limit, and ETS table memory through `ExRIM.Store.ETS.stats/1`. The limit counts keys. Use compact keys and the memory reading to size the table for the service.

Pass `compressed: true` to opt into OTP's ETS compression. ETS stores the key unchanged and leaves immediate terms such as small counters and phase atoms inline. The compressed representation adds a word of allocation metadata per record on OTP 29. With these small slots, that overhead increased table memory in the benchmark, so the default uses uncompressed storage. [ETS compression option](https://www.erlang.org/doc/apps/stdlib/ets.html#new/2) · [OTP representation](https://github.com/erlang/otp/blob/OTP-29.1.2/erts/emulator/beam/erl_db_util.c#L3304-L3319)

Each runtime binds to one table lifetime. When the owner stops, OTP frees the table, including its closed slots. Operations on the old handle return `{:error, :store_unavailable}`. A restarted owner creates an empty table with a different identifier. Retire a completed volatile namespace only once its traffic is fenced. Require a fresh service epoch before issuing new episode references after a reset. Use a durable store for a long-lived namespace that must accept requests across store restarts. ETS permits writes by local BEAM processes, so keep the table handle within trusted application code and use ExRIM for transitions.

## In-memory store

The Memory and DETS adapters take a `server:` option and an optional `timeout:` in milliseconds. Calls time out after five seconds by default.

Start a process under the host application's supervisor.

```elixir
children = [
  {ExRIM.Store.Memory, name: MyApp.RelationshipStore}
]

Supervisor.start_link(children, strategy: :one_for_one)

rim =
  ExRIM.new(store: {ExRIM.Store.Memory, server: MyApp.RelationshipStore})
```

The memory store keeps its state for the lifetime of the process. A restarted memory store begins with empty slots. Use durable storage for a relationship that may receive delayed commands across a store restart.

## Local disk store

```elixir
children = [
  {ExRIM.Store.DETS,
   name: MyApp.RelationshipStore,
   table: :my_app_relationships,
   path: "/var/lib/my_app/relationships.dets"}
]

Supervisor.start_link(children, strategy: :one_for_one)

rim =
  ExRIM.new(store: {ExRIM.Store.DETS, server: MyApp.RelationshipStore})
```

Use an existing writable directory and one owner per physical file. Use a fixed atom for the table identifier and keep the path stable across restarts. The adapter serializes each compare-and-swap and synchronizes the file before reporting success. It reserves the expanded path and the table identifier within one BEAM instance. Deployments that share data across nodes need a store that coordinates writes across those nodes.

### Save a local checkpoint

Use `ExRIM.Store.DETS.checkpoint(MyApp.RelationshipStore, "/var/backups/my_app/relationships.dets")` with a new destination in an existing writable directory. The store pauses operations while it copies the table, including idle slots. It synchronizes and closes the copy before publishing it without overwriting an existing file. Use a local filesystem with hard-link and directory sync support.

Open the checkpoint with a DETS store to inspect or restore it in isolation. To resume an existing namespace, recover through every committed revision, including writes whose replies may have been lost. An older copy can contain lower generations and revisions. If you cannot establish that recovery reached the last commit, fence old commands by requiring a new service epoch at ingress and issuing fresh episode references. Changing the filename alone leaves the old references usable.

## PostgreSQL

Apply the [schema](../priv/postgres/schema.sql) to the target database. Supply a supervised Postgrex connection or pool from the host application.

```elixir
runtime =
  ExRIM.new(
    store:
      {ExRIM.Store.Postgres,
       driver: Postgrex,
       connection: MyApp.RelationshipDatabase,
       namespace: "relationships-v1"}
  )
```

The adapter issues separately committed statements through the connection. First writers compete on the composite key of namespace and relationship key. Updates match the expected revision. Use compact namespaces and keys that fit together in the database index, and use the same namespace and primary database for writers that share keys. Configure the database's commit and replication settings for the acknowledgments your service requires. A backup captures state at a recovery point. Use the server's backup and WAL recovery tools to reach the intended point before resuming traffic. [PostgreSQL backup and recovery](https://www.postgresql.org/docs/current/backup.html)

## Write an adapter

Implement `ExRIM.Store` with these callbacks.

| Callback | Contract |
| --- | --- |
| `load(key, options)` | Return the current slot, `:not_found`, or a storage error. |
| `compare_and_swap(key, expected_revision, next_slot, options)` | Atomically compare the current revision and write the slot if it matches. Return `:ok` after committing, `:conflict` when the revision differs, or a storage error. |

An absent key has revision zero. A successful write replaces the whole slot and increments the revision by one. Return a consistent snapshot from `load/2`. Preserve idle slots with positive revisions so that closing a relationship retains its last generation. Losing that information can allow old commands to address a later episode.

For a relational database, implement compare-and-swap with a conditional update and a unique key for first insertion. The comparison and update belong in one atomic database operation. The behaviour contract also applies to a custom store's error paths. A failure during a write can leave its outcome unknown. Surface that outcome as a storage error so that the caller can reconcile it.

## Conflicts and retries

The runtime retries only `:conflict` responses from compare-and-swap. It rereads the slot and recomputes the transition before each attempt. Set `max_retries: 0` for one compare-and-swap attempt. The default allows eight retries.

A write timeout can occur while the server is still processing the request. The built-in adapters report an uncertain write as `{:error, {:commit_unknown, reason}}`. A DETS insert or sync failure takes that store out of service until restart. After reconciliation, a caller can use the current phase and generation to decide how to proceed. A repeated command is safe for the addressed generation and can return a different reply once state has advanced. [GenServer call semantics](https://elixir.hexdocs.pm/GenServer.html#call/3)

Each command acts on one relationship key. Commands on distinct keys in the built-in protocol commute at the level of resulting slot state. Applications that depend on shared capacity or other cross-key state must enforce those constraints at their transaction boundary.

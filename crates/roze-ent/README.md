# roze-ent SQL runtime

The workspace package `roze-ent` 1.0 provides entity queries, mutations,
pools and local transactions for PostgreSQL, MySQL and SQLite. Its SQLx
drivers are selected with the `postgres`, `mysql` and `sqlite` features.
The independently pinned 0.1 code generator is a build-time dependency of
`rozectl`. Generated services use the workspace runtime.

Generate with `rozectl model generate example/user.sql --format sql --out <service>`.
For a local checkout use `--roze-source path` inside the Roze workspace.
A Git dependency must point at a revision containing this runtime.

```rust
use crate::model::UserRepository;

let tx = ctx.write_db()?.begin().await?;
let users = UserRepository::on(&tx);
let user = users.find_by_id(1).await?;
let page = users.select().eq("username", "Ada".to_owned()).page(0, 20);
let matches = page.all(&tx).await?;
tx.commit().await?;
```

- `ctx.model().user()` routes reads and writes through the service context.
  Use `UserRepository::on(&tx)` for a transaction or a specific shard.
- `eq` uses physical column names and bound values. Use the field's SQL
  type. Tenant models require `.tenant(value)` on the repository. Soft-deleted
  rows are hidden. Single-row delete requires the full primary key.
- Insert takes a complete model, including the primary key. Assign IDs
  explicitly. The returned model is the input, without database-generated
  values. Reload to observe triggers or column transformations.
- Raw statements require trusted SQL. Bind all user data separately.

## Relations

The generator resolves edge fields against the physical column names in
`schema.ent`. Each participating repository supplies its own tenant scope.
For example, with an inverse orders edge and a groups edge through memberships:

```rust
use crate::model::group;
let client = ctx.model();
let users = client.user();
let orders = client.order();
let memberships = client.membership();
let groups = client.group();
let rows = users.query()
    .where_groups_with(&groups, &memberships, [group::id_eq(5)]).await?
    .order_by_id_desc().limit(20)
    .all_with_orders_and_groups(&orders, &memberships, &groups).await?;
```

The relation filter runs before root pagination. Eager loading batches
foreign keys across roots. An ordinary or composite edge adds one target
query. A through edge also queries the join table. Each pair shares its
root query. Two-level paths have `all_with_<edge>_then_<next>` helpers.
Use `all_with_<edge>_nested` with a closure for deeper paths. Nullable
foreign keys match negative relation filters. Use `query_<edge>` on one
row or `traverse_<edge>` to continue filtering. Through relations support
`add_*`, `remove_*` and `clear_*`. Supply a complete join model directly
to its repository when the join table requires additional data.

## Writes, hooks and caching

```rust
use crate::model::user;
let affected = users.update_many()
    .where_any([user::id_eq(1), user::id_eq(2)])
    .add_score(3).await?;
let deleted = users.delete_many_by_ids(vec![1, 2]).await?;
```

- `insert_many` and `upsert_many` use a single parameterized statement.
  Size batches to fit the driver bind limit. `delete_many_by_keys` matches
  complete composite tuples. An unfiltered `update_many` or `delete_many`
  affects every visible row. Order and pagination are rejected for writes.
- Use `set_*` and `clear_*` with `save()`, or use `add_*` and `subtract_*`
  as atomic terminals. Arithmetic preserves SQL NULL. Bulk deletion honors
  soft-delete metadata. Protected columns cannot be assigned directly.
- Register `UserMutationHooks` with `client.use_user_mutation_hooks(&hooks)`
  or `users.with_mutation_hooks(&hooks)`. The generated builders support
  `around`, `policy` and `mixin`. Write callbacks observe SQL execution.
  They may run inside a transaction that is later rolled back.
- Cache-enabled services use the configured positive and negative TTLs
  for primary and unique lookups. Key changes evict both old and new
  entries. Raw connections, redacted rows and projections bypass row caching.
  Use `ctx.model().transaction(|tx| Box::pin(async move { ... }))` for
  multi-step writes. The transaction client bypasses cached reads and
  coalesces invalidations until commit. Rollback discards the pending set.
  A cache error after commit cannot undo the database commit.
- `Repository::on(&tx)` has no service cache or registered hooks. Use the
  transaction client when application cache invalidation is required.

The [generated-service test](../../apps/rozectl/tests/ent-runtime/fixture.rs)
exercises these APIs with SQLite and an in-memory cache double by default.
Set `ROZECTL_TEST_REDIS_URL` for standalone Redis or supply comma-separated
seeds in `ROZECTL_TEST_REDIS_CLUSTER_URLS` for Redis Cluster. Cached misses
read the primary. Values and negative entries keep the existing `Value` and
`Missing` formats. Readers can retire legacy `Loading` markers. New fills
use a separate binary key in the same hash slot for up to 30 seconds.
The owner alone may publish. After two seconds of contention a reader may
load directly without populating Redis. Allow EVAL, GET, SET and DEL on
both payload and reservation keys (binary prefix `\xffroze:fill:`).


## Durable invalidation and rolling upgrades

Regenerate cache-enabled models together with the runtime. Use model client
transactions for durable delivery. Autocommit repository writes, raw SQL
and transactions on a connection without a service cache do not enqueue.
The outbox stores cache keys, including unique lookup values. Restrict access
as you would for application data.

1. Provision [MySQL](migrations/cache_outbox.mysql.sql) or
   [PostgreSQL and SQLite](migrations/cache_outbox.sql) on each primary.
   Without pre-provisioning, first use creates the table outside the business
   transaction. A pre-provisioned runtime needs SELECT, INSERT and DELETE.
   Use a distinct, stable Redis namespace per physical cache sharing a database
   (at most 256 UTF-8 bytes including the separator).
2. Start recovery on **each primary** when constructing the service. Retain
   the handles in the service context. Dropping the last clone stops a worker.

```rust
let mut recovery = Vec::new();
for db in database_runtime.primaries() {
    recovery.push(model::ModelClient::start_cache_recovery(db, &cache).await?);
}
```

The business transaction appends an immutable deletion plan before commit.
Rollback discards both. After commit the client tries deletion and acknowledgement
up to three times with a two-second timeout per attempt. An error downcastable to
`roze_cache::PostCommitInvalidationError` means SQL already committed. Never
repeat the mutation. Recovery runs immediately at startup and polls every
two seconds, processing up to 32 plans per page. Call
`ctx.model().recover_cache().await?` for a manual page on a direct primary.
Deletion is idempotent. Concurrent workers and interrupted acknowledgements
can repeat a deletion. A receipt only removes its own event.

Every generated cache lookup checks the primary for outstanding work with
one indexed probe. While a plan is pending, reads in that namespace use the
primary and skip fills. Monitor the table for persistent backlog. Keep the
old workers and database table until all plans are acknowledged on rollback.

### Mixed versions

Payload-only DEL from an older binary cannot fence a newer fill. Older
binaries also cannot see SQL invalidation plans. For strict consistency route
cache-sensitive traffic to upgraded instances or disable legacy caches.
Use the following sequence on upgraded instances sharing the same namespace.

1. Set `ROZE_ENT_CACHE_MIXED=1` during overlap. Generated reads use the
   primary. Writes still invalidate the old keys.
2. Drain old writers and in-flight requests. While bypass is still enabled,
   set the same fresh `ROZE_ENT_CACHE_EPOCH` on **all** upgraded processes.
   Writes now invalidate both legacy and epoch keys. Drain outstanding plans.
3. Unset `ROZE_ENT_CACHE_MIXED` and keep the epoch stable. New fills use the
   fresh key space even if a legacy fill published late. Before downgrading,
   re-enable bypass and drain writes. Never reuse a retired epoch.

With no epoch the existing v1 key format remains the default.

## Graph reads

Graph loaders propagate primary reads to target and join repositories.
Pass repositories from the same transaction throughout a traversal. Custom
connection wrappers must forward `ConnectionTrait::transaction_ref`.
Terminal reads respect an existing smaller limit, including zero.

## Migrating existing services

`rozectl diff model` previews changes. `--update` translates the old
`sea-orm` marker to `roze-ent` and replaces the generated dependency.
Review hand-written modules and preserved `*_ext.rs` files that import
SeaORM. Replace ActiveModel operations with entity writes and pass
`roze_ent::DatabaseTransaction` to the SQL outbox. Existing Toasty projects
keep their backend unless explicitly switched.

Use the generated query and mutation builders above for graph and bulk work.
The runtime uses affected-row counts in place of SeaORM result structs.
Check callers of ActiveModel and legacy validation builders before deploying.
Regeneration does not run schema migrations.

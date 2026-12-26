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
Upgrade invalidating writers together or isolate namespaces during rollout.
Old writers deleting only the payload cannot cancel a new reservation.

After SQL commit, generated transaction clients attempt cache invalidation
up to three times with a two-second timeout per attempt. On failure, downcast
the error to `roze_cache::PostCommitInvalidationError` and retry only
`cache.invalidate(error.plan())`. Replaying the transaction can duplicate
writes. Clones of that RedisCache retry pending keys on subsequent model reads
and bypass stale entries if cleanup fails. Pending keys are process-local.
Cross-process recovery after a crash requires durable application-level retry.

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

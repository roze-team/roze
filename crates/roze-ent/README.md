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
Set `ROZECTL_TEST_REDIS_URL` for the live cache checks. Cached misses read the
primary. Each fill reserves its Redis key for up to 30 seconds and replaces
the reservation only if it still owns it. A concurrent invalidation removes
the reservation, including for negative results. The Redis ACL must allow
single-key EVAL, GET, SET and DEL. Upgrade readers sharing a namespace
together or switch namespaces, since older readers cannot decode the
temporary Loading envelope.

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

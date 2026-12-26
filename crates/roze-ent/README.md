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
   For existing three-column tables apply the [queue upgrade](migrations/cache_outbox.upgrade.sql) once. For fresh tables also create the [due index](migrations/cache_outbox.index.sql).
   Without pre-provisioning, first use creates or upgrades the table outside the business
   transaction. A pre-provisioned runtime needs SELECT, INSERT, UPDATE and DELETE.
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
up to three times with 5 ms then 15 ms backoff. Redis gets 600/600/900 ms.
SQL acknowledgement has independent attempts of 5000/1500/1500 ms.
This lets a slow first acknowledgement finish without tearing down the
database connection. The error chain identifies the failed stage. Cluster deletes run up to eight same-slot
pairs concurrently. A Redis health check warms the shared connection
and retries transient connection failures with bounded PING attempts. A successful
deletion is remembered for the remaining attempts. An error downcastable to
`roze_cache::PostCommitInvalidationError` means SQL already committed. Never
repeat the mutation. Recovery runs immediately at startup. Idle polls back off from 250 ms
to two seconds. Each worker reads up to 32 due IDs and claims up to four
deliveries concurrently. Claims expire after 30 seconds and renew between
chunks of 128 keys. A failed delivery keeps its payload and backs off from
250 ms to 60 seconds. Other deliveries continue. Keep database clients'
clocks synchronized. The lease owner alone can record retry or completion.
As with any at-least-once queue, a crash after DEL can repeat a deletion.

Call `ctx.model().recover_cache().await?` to retry one page immediately on
the direct primary. This skips scheduled delays but respects active claims.
Monitor outstanding plans, attempts and available_at (Unix milliseconds).
Keep the old workers and database table until plans are acknowledged on rollback.

### Model read permits

A standalone warm hit uses two Redis scripts. Each checks the executing primary's
replication ID via INFO replication. Allow INFO, EVAL, GET, SET, DEL and
PTTL. Missing identity or Redis errors bypass the model cache. A promoted
replica cannot reuse its predecessor's permits or publish its pending fills.
Positive and negative payloads retain their wire format. Their same-slot
reservation key records the publishing primary until expiry. Untagged or
mismatched entries count as cold misses.

Use a distinct namespace per independent database. One reader reserves a
200 ms permit, checks the outbox under the SQL gate and promotes the nonce
without extending its TTL. Peers retry after 1 and 2 ms before falling back
to SQL. Concurrent primary fallbacks for the same key and result type
can share a query only if they arrived before it started. Non-sharded
transactions prepare the queue once per cache instance. A pending plan blocks refresh for at most 10 ms per check.

Before commit the generated writer takes the same SQL gate and writes
the outbox event while revoking the permit in parallel. MySQL retains one
lock row per namespace under a reserved `!` scope to avoid InnoDB gap-lock
deadlocks. These rows are outside delivery queues and survive rollback of
subsequent transactions. Count only hexadecimal scopes when monitoring
backlog. PostgreSQL and SQLite convert a transient gate into the event. Permit I/O
has a 50 ms timeout. If deletion is unconfirmed the writer waits out the
200 ms lifetime under the gate. Direct outbox users must also revoke under
the gate before committing. This requires working expiration and a single
serving standalone primary. For same-ID restores or external writes bypass
the cache and rotate the epoch before resuming.

### Redis Cluster and partitions

Generated cluster transactions atomically write the deletion plan and
a revision snapshot on the SQL primary. A single permanent row stores a
UUID epoch followed by 64 four-digit hexadecimal counters. A legacy scalar
UUID represents all-zero counters. Each exact invalidation key selects a
bucket using FNV-1a over its UTF-8 bytes. Advance each touched bucket once
under the row lock, including old and new lookup keys. A collision evicts
extra entries. Counter overflow or an unknown key set rotates the epoch.
The bucket count, encoding and hash are part of the wire protocol.

Use prepare_cluster before the first transaction. The generated reader
derives the key revision from the snapshot and checks it together with
the executing Redis replication ID. A stale primary or delayed fill cannot
supply an old tag for a changed bucket after commit. Unrelated buckets
remain warm. Deletes group payloads and reservations by actual Redis slot
in chunks of 128 keys. The one- and two-slot paths avoid spawning tasks.
Autocommit writes rotate separately, so use transactions for crash safety.

Concurrent cluster readers on one cache instance share the entire lookup
for a given model key and result type, including the revision query,
Redis access and any primary fill. While one lookup runs, the next group
can form. A group closes **before** its SQL query begins. Requests arriving
after that point cannot receive the earlier result, even when its Redis
operation is still in flight. Errors are never memoized and cancellation
allows another waiting caller to run its own lookup. Different keys can
share only the revision check under the same admission rule.

After an initial SELECT, the next reader can conditionally mark the
same revision row on the SQL primary. A successful grant allows sequential
and different-key hits for 12 ms measured from before the request. A slow
or rejected grant cannot extend this window. A version change suppresses new grants
for 120 ms, leaving batched SELECTs on the write-heavy path. If a grant
misses its deadline but SQL still reports the same version, retry after
6 ms instead. Neither backoff authorizes any cache hit.
A writer with a marked row holds its exclusive lock for one full window
before commit. The marker survives disconnection and rollback. Only the
first writer after a grant pays this wait, even if readers have exited.
After expiry, loss of SQL authority blocks reuse. This assumes monotonic
clocks that advance during execution. Restart readers after VM suspension
or snapshot restore. Drain all older writers before enabling leases and
stop lease readers before downgrading writers. Keep one
authoritative SQL primary and one Redis topology per namespace and give
each shard an independent cache instance. Keep reserved `!` rows on all
backends. Drain older writers and rotate the epoch as described below
before enabling reads after upgrades, restores or topology changes.

Set `ROZECTL_ENT_BENCH=1` on a live generated-service test with a dedicated
database and Redis. The benchmark compares 4,000 hot reads at concurrency
eight using individual SQL checks versus the topology-specific path. It reports throughput, P95,
renewal checks and fallback queries, then drains 256 plans with two consumers.
A check counts a guard acquisition, which can issue multiple SQL statements.
The benchmark also exercises the gate in both directions.

On isolated test instances set `ROZECTL_ENT_MIXED_BENCH=1` for eight readers
and two writers (4,000 reads and 200 transactions). The fixture checks
each read against writes acknowledged before that read began.
Add `ROZECTL_ENT_HEAVY=1` for 32 readers and eight writers (16,000 reads
and 800 transactions). Set `ROZECTL_ENT_KEYS=16` to rotate across 16 keys
(default 1, maximum 256) with per-key floors and final primary checks.
The fixture counts revision probes and read-through
loader invocations during the measured interval. These count callbacks,
excluding warmup, final assertions and writer SQL. Use `ROZECTL_ENT_FAULT=split` with a cluster and
`ROZECTL_SPLIT_SEEDS` pointing at another independent writable test
cluster. This models two divergent views of the same keys and exercises
both directions without changing the cluster election policy. It also holds
an old read across a commit on the other cluster and checks a later caller
on the same cache instance independently.

For fault injection use a fresh `ROZECTL_CHILD_NAMESPACE={test}:run-id`.
With `ROZECTL_ENT_FAULT=pause`, wait for `READY pause`, issue
`CLIENT PAUSE 3500 ALL` on the serving node and enter `pause` on stdin.
After the pause expires enter `resume`. With `ROZECTL_ENT_FAULT=promote`,
wait for `READY promote`, trigger failover for slot 6918, restore the old
node as a replica and enter `promote` once the new primary is serving.

### Mixed versions

Previous generators cannot revoke read permits. Enable mixed mode on upgraded instances before serving traffic alongside any older writer. Payload-only DEL from an older binary cannot fence a newer fill. Older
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

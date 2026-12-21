# Roze 构建依赖与 RPC 故障诊断审计

后续的资金服务实测、测量条件和解析器对照见 [Linux 构建和 Logos 基准](p0-linux-benchmark.md)。下文数据保留初次审计时的范围。

## 后续 P0 与 P1 验收

Windows 离线测试通过配置中心 63 项、RPC 库 83 项、两跳 RPC 集成 1 项、rozectl 库 183 项和命令行 39 项，另有 14 项按仓库设置忽略。日志覆盖率脚本通过 3 项。资金服务 b02d20b 原版及隔离候选的 catalog_reads 测试分别通过 8 项。候选补丁仅在业务副本验证，未合入业务仓库。上述测试不代表生产覆盖率。

### 服务端诊断

在业务拒绝发生处选择一种记录方式。已有 RozeError 的调用点使用 `business_failure`。直接构造 tonic Status 的服务可在 `run_method` 内返回下列错误。

```rust
return Err(roze_rpc::business_status(
    "customer_not_in_catalog",
    tonic::Status::unavailable("catalog_unavailable"),
));
```

原因仅放入本地错误源，终态事件增加 `business_reason`。已有错误源时保留原错误源，调用方应改用显式日志。无需增加响应头、错误正文或公开码。禁止用客户标识、敏感值或任意后端错误文本作为原因。未配置注册快照与客户未进入目录是两种情况，只有调用点能判断具体原因。

对单个服务、完整时间范围内的结构化 JSONL 事件进行离线抽查，保留请求开始、结束及业务失败事件。可先在测试环境生成一组明确包含失败请求的样本。

```sh
node --test scripts/audit-rpc-coverage.test.cjs
node scripts/audit-rpc-coverage.cjs < service-window.jsonl
```

按 request_id、trace_id、span_id 三项匹配，每个跨度仅允许一次开始和一次终态。分母为失败和拒绝的终态数，分子为完整配对且有有效原因的失败和拒绝数。一个跨度记录多个原因也只计一次。技术故障和上游转发也可能计入分母，应按目标服务选择业务样本。未配对、无失败样本、格式错误、缺关联字段或覆盖不足都返回非零。配对率仅表示导出样本内的完整度，不能发现全部丢失的请求，不能代替真实流量的端到端统计。仅输出计数与比例。

### 配置和部署检查

命令示例见 [doctor 预检](usage/rozectl-api.md)。配置中心的本地版本从 0 开始，成功应用新值时增加。监听失效或新配置校验失败时，观察状态与上一个有效版本同时可查。对快照文件的检查不等于运行中的服务已经应用该快照。发布前还需使用只读业务探针校验实际返回值。

在部署清单中明确唯一预期的进程管理器和两个实例名称。检查返回 duplicate_instances 时暂停发布，核对双方的进程标识、配置路径、监听端口及流量归属。实际切换应在单独授权的变更窗口执行。保留旧管理器定义和制品，切换后复查管理器、业务探针和错误率。需要回滚时先避免双实例，再恢复上一个已验证的定义与制品。本次未切换管理器或调整线上流量。

基线为 Roze f80bd27f2、Cargo 1.98.0、Windows MSVC 宿主，目标 x86_64-unknown-linux-gnu。检查了 65 个成员的元数据、工作区依赖图，以及下列关键源码路径。业务侧以相邻工作区 ea64b91 的本地文件为样本。两处工作区均有既有修改。此检查不包含生产主机取证、逐行全库审查或实际 Linux 编译。

## 1. 可重复的依赖基线

每行独立执行 cargo tree，使用锁文件、默认特性及 normal 和 build 边。按包名与版本去重，含根包，同名同版不同来源合并。多版本列为存在多个版本的包名数。不能将各行相加，也不能从包数推算编译耗时或内存。

| 范围 | 包版本数 | 多版本 | 主要驱动 |
|---|---:|---:|---|
| workspace | 579 | 33 | Redis、MongoDB、两套三驱动 SQLx |
| roze-core | 1 | 0 | 无 |
| roze-config | 208 | 6 | Redis |
| roze-rpc | 234 | 7 | Redis |
| roze-middleware | 241 | 8 | Redis |
| roze-log | 246 | 6 | Redis |
| roze-db | 296 | 17 | Redis、SQLx 0.8.6 三驱动 |
| roze-sqlx | 145 | 7 | SQLx 0.9.0 三驱动 |
| rozectl | 380 | 18 | Redis、MongoDB、SQLx 0.9.0 三驱动 |
| 支付 RPC 客户端集成包 | 266 | 9 | Redis |
| 结算 RPC 服务 | 449 | 24 | Redis、MongoDB、SQLx 0.8.6 三驱动 |
| Web API | 495 | 25 | Redis、MongoDB、SQLx 0.8.6 三驱动 |

在待测工作区根目录运行，需提前缓存锁定依赖。脚本输出逐行 JSON，包含多版本清单。可用环境变量 AUDIT_TARGET 改目标，用 AUDIT_NO_DEFAULTS=1 做对照。

~~~sh
node scripts/audit-dependencies.cjs --workspace roze-core roze-config roze-rpc roze-middleware roze-log roze-db roze-sqlx rozectl
node scripts/audit-dependencies.cjs roze-grpc roze-transaction-sql
AUDIT_NO_DEFAULTS=1 node scripts/audit-dependencies.cjs roze-grpc roze-transaction-sql
cargo tree --locked --offline --target x86_64-unknown-linux-gnu -p roze-db -e features -i sqlx-mysql@0.8.6
~~~

## 2. 依赖来源和改动顺序

1. **优先收窄生成项目。** apps/rozectl/src/generator/mod.rs 第 54、4523、5549 行的 RPC 清单包含 24 个 Roze 包，补依赖时会加入缺项，包括 roze-db 和 roze-mongo。结算服务 svc/mod.rs 直接持有可选 Mongo 连接，运行时关闭仍需编译。Web API 经活动 RPC 包间接引入 Mongo。应让清单、上下文、初始化和更新逻辑共同受能力选择控制，客户端只依赖协议与调用代码。保留旧项目显式依赖，验证二次生成无差异，空 RPC 与纯客户端的树不应出现数据库驱动。CLI 自身还经 roze-ent 引入 Mongo 和 SQLx，工具依赖应单独计量。
2. **拆分 SQL 后端。** 根 Cargo.toml 第 107–108 行在 SeaORM 和直接 SQLx 两条线上均启用 MySQL、PostgreSQL、SQLite。roze-db 继承 SeaORM 1.1.20，roze-sqlx 和 roze-migration 使用 SQLx 0.9。结算样本只见 0.8.6，但业务声明 PostgreSQL 仍得到三驱动。先从共享声明移出后端，再逐个转发 feature，检查同一构建内其他依赖的特性合并。保留兼容组合，按单后端、全后端及无后端分别测试。禁止直接强制覆盖跨版本 SQLx。
3. **分离限流配置和执行器。** roze-core 清单无依赖。roze-config/src/lib.rs 第 233、1617 行引用限流类型，roze-rate-limit/src/lib.rs 第 577 行起直接使用 Redis。配置解析由此带入 Redis，影响 RPC、日志和数据库。可先抽出配置类型及校验并保留原路径重导出，再让 Redis 存储可选。中间件 signature.rs 和 lib.rs 第 1210 行另有直接依赖，需同步处理防重放等功能。选择 Redis 却未编入时应明确报错，不能静默降级。
4. **利用现有开关。** 元数据中明确声明 default 的成员为 roze-http（空）、roze-kafka（memory）、roze-grpc（build）、roze-transaction-sql（toasty）。后两者单独关闭默认特性后分别从 100 降为 72、278 降为 204，后者仍有三驱动。roze-rpc 已关闭 roze-grpc 默认项。核对调用方是否需要代码生成、Toasty 或 mysql_async，再调整模板。两份锁文件未检出 image 或名称含 jpeg 的包，需要原始构建命令和锁文件定位。

## 3. 从业务故障到 HTTP 响应

| 位置 | 已有行为 | 诊断缺口与验证 |
|---|---|---|
| roze-rpc/src/rpc.rs 第 1014、1151 行 | 写入错误码和分类，恢复 fallback、Unavailable 及 Retry-After | 普通映射未按任意业务码重建原因。DeadlineExceeded 在该转换中进入 Internal，需在转换前记录原始 gRPC 状态 |
| 同文件第 388、818、1698 行 | 尝试结果区分超时，部分状态可重试 | 关联每次尝试序号、剩余预算、调用耗时及最终状态。区分本地预算耗尽、对端超时、熔断和业务拒绝 |
| roze-error/src/lib.rs 第 342 行 | 通用 From<Status> 转为 Internal 字符串 | 审查直接使用问号转换的调用点，测试与专用 error_from_status 的差异 |
| roze-rpc/src/rpc/method_observation.rs 第 118–164 行，roze-log/src/lib.rs 第 671、699 行 | 方法终态事件已有请求和追踪 ID、方法、分类、码及耗时，日志支持 JSON | 业务失败点增加白名单 reason 字段，通过同一 trace_id 关联。不要将原因写进公开消息、fallback 响应或高基数指标 |
| roze-config/src/config_center.rs 第 63、411 行 | 有版本、更新结果和错误状态 | 额外记录业务快照是否配置、最近成功加载时间、生效版本、规则数与过期状态。配置中心版本不能证明目录已生效 |
| roze-health/src/lib.rs 第 164、210 行，roze-rpc/src/health.rs 第 58 行 | 可注册依赖检查，RPC 汇总就绪报告 | 全局必需数据缺失才影响整体就绪。单客户未命中只影响该请求，独立业务探针使用合成样本 |

按故障描述，快照未配置与客户缺规则应分别在加载和查询处记录 registration_snapshot_unconfigured、customer_not_in_catalog。未在当前样本定位到资金服务实现或该公共错误码的具体生成点。回归用例应覆盖缺配置、损坏快照、旧版继续服务、空目录、单用户缺失、恢复及超时。逐项断言 HTTP 状态、原业务码、消息、响应体和重试头保持原契约，内部日志可通过追踪 ID 找到原因且不含个人信息。前端布局另行处理。

## 4. 性能基线和发布门槛

根清单仅定制 dev 依赖调试信息和 compact，compact 关闭增量。工作区 CI 使用 Swatinem/rust-cache，无法据此推断构建机命中率。本机 PATH 未发现 sccache。两仓 Redis 分别为 1.4.1 和 1.6.0，MongoDB 为 3.7.0 和 3.8.1，同一框架提交不保证产物可复用。

| 阶段 | 执行与验收 |
|---|---|
| P0 构建隔离 | 同机先限制同时构建的项目数为 1，固定 Linux 主机、工具链、锁文件、链接器及目标包。以独立空 target、预取源码、禁用编译缓存执行 cargo build --locked --release -p 包名 --timings -j 1。用独立 cgroup 的 memory.peak 计整个进程组，记录 OOM、交换和耗时。确认余量后再比较 -j 2。各轮至少三次，报告中位数和最大值，目标全量 ≤15 分钟、峰值 ≤4 GB |
| P0 增量与缓存 | 分开测无改动、修改一处业务实现、修改公共接口。复用同一 target，明确 dev 与 release 的增量配置，目标业务增量 ≤30 秒。跨仓先预热 A，再用独立 target 构建 B，按 B 的缓存命中数除以命中加未命中数计算，单报不可缓存次数，分母为零时不报百分比。目标 ≥90% |
| P0 可观测性 | 用已知请求总表核对入口、跨服务调用和终态事件可关联的请求占比。以全部业务失败为分母核对有效原因覆盖率，未知值不计入，两项目标均为 100% |
| P1 部署 | apps/rozectl/src/main.rs 第 3902 行的 doctor 已检查工具、配置、端口和 TCP。扩展只读预检，按实例核对进程管理器、PID、监听端口、二进制摘要和配置版本，区分计划内多实例与重复托管。先验证合成业务请求再切流，保留旧二进制、配置及原托管定义以回滚 |

以上目标尚无生产测量值。每次只改变一组因素，先复测依赖树及兼容性，再比较耗时和内存，未达标时撤回对应特性或模板变更。

## 5. P0 实施记录

以下结果相对于第一节的基线，目标仍为 x86_64-unknown-linux-gnu。表中每一行独立解析。工作区统一构建时 Cargo 合并特性，仍有 579 个包版本和 33 个多版本包名。构建单服务请指定 -p。

| 模块 | 原默认 | 当前默认 | 当前精简 | 选择 |
|---|---:|---:|---:|---|
| roze-config | 208 | 191 | 191 | 自动移除 Redis |
| roze-log | 246 | 229 | 229 | 自动移除 Redis |
| roze-rate-limit | 126 | 126 | 36 | 关闭默认特性后仅内存存储 |
| roze-rpc | 234 | 234 | 218 | 关闭默认特性后移除 Redis |
| roze-db | 296 | 282 | 260 | 仅 PostgreSQL |
| roze-sqlx | 145 | 145 | 136 | 仅 PostgreSQL |
| roze-transaction-sql | 278 | 278 | 180 | 仅 PostgreSQL，不启用 Toasty |
| roze-orm | 182 | 182 | 157 | 仅 PostgreSQL |
| roze-middleware | 241 | 241 | — | 防重放等仍需要 Redis |
| rozectl | 380 | 380 | — | CLI 仍包含数据库检查和中间件 |

### 构建资源

Linux 构建机在业务工作区根目录执行以下命令。预检和构建共用同一把 flock 锁，默认路径是用户主目录下的 .roze-build.lock。跨账号或容器须显式设置 ROZE_BUILD_LOCK 指向同一个可写的锁文件，所有参与者都需要使用该入口。普通 cargo build 不受影响。

~~~sh
ROZE_BUILD_PREFLIGHT_ONLY=1 bash /path/to/roze/scripts/build-service.sh my-service
ROZE_MIN_AVAILABLE_MIB=4096 ROZE_BUILD_JOBS=1 bash /path/to/roze/scripts/build-service.sh my-service
~~~

默认要求 4096 MiB 可用内存，取主机 MemAvailable 与可见 cgroup v2 上限剩余量的较小值。这是启动门槛，不能限制构建峰值。使用独立的 cgroup 记录 memory.peak，构建日志记录锁等待结束后的耗时及 Cargo 退出码。回滚时恢复原构建命令。

### 驱动选择与兼容性

默认保留 MySQL、PostgreSQL、SQLite。示例为本地路径依赖，使用 Git 时保留业务项目的来源和经过验证的版本。

~~~toml
[dependencies]
roze-db = { path = "../roze/crates/roze-db", default-features = false, features = ["postgres"] }
roze-transaction-sql = { path = "../roze/crates/roze-transaction-sql", default-features = false, features = ["postgres"] }
~~~

同一服务的 roze-orm、roze-sqlx、直接 SeaORM 和 SQLx 依赖也应按实际使用选择后端。原先对 roze-transaction-sql 设置 default-features = false 来关闭 Toasty 的项目，升级前应检查驱动是否由数据库连接提供方启用，必要时显式添加对应后端。要使用 Toasty 则增加 toasty。roze-migration 仍编入三驱动。回滚到全后端可恢复默认项，或显式开启 mysql、postgres、sqlite 三个特性。

~~~sh
AUDIT_NO_DEFAULTS=1 AUDIT_FEATURES=postgres node scripts/audit-dependencies.cjs roze-db roze-sqlx roze-transaction-sql roze-orm
AUDIT_NO_DEFAULTS=1 node scripts/audit-dependencies.cjs roze-rate-limit roze-rpc
~~~

roze-config 保留原限流配置类型和校验。roze-rate-limit 与 roze-rpc 的 redis 特性默认开启。关闭后，显式 Redis 和 Auto 解析到 Redis 时，构造限流器会报错。启用 redis 即可恢复。其他依赖仍可通过 Cargo 特性合并启用 Redis。

新生成的 RPC 项目默认启用可选依赖 roze-mongo。无需 MongoDB 的服务可以在自身 Cargo.toml 的 features.default 中去掉 roze-mongo，或在依赖该项目时关闭默认特性。若仍配置了 MongoDB，启动将报告缺失特性。使用 Mongo 模型的项目必须保留该特性。旧项目执行 --update 时保留非可选声明。既有项目若要精简，先把直接依赖 roze-mongo 改为 optional = true 并使用 Cargo 的同名隐式特性，再运行 --update。恢复默认列表中的 roze-mongo 即可重新启用。

### RPC 诊断

业务逻辑在确定原因的位置返回原错误，原因只写内部日志。使用代码中预先定义的静态原因，禁止传入客户标识、凭据、配置内容或原始错误文本。

~~~rust
return Err(roze_rpc::business_failure(
    &request_ctx,
    "customer_not_in_catalog",
    existing_error,
));
~~~

rpc.business.failure 记录 reason、error_kind、code、可选数值 business_code、request_id 和 trace_id。原因只接受 1 至 64 字节、以小写 ASCII 字母开头的小写字母、数字及下划线组合，其他输入记录为 invalid_reason。未接入的业务不会自动生成原因。原方法终态事件保持独立，统计失败次数时不要重复计数。

重试流程最终返回 DeadlineExceeded 时，rpc.client.timeout 记录方法、尝试序号、耗时、剩余预算和 deadline_source。call 表示调用返回超时，不能据此断言对端发生故障。local_deadline 表示本地上下文到期，insufficient_deadline_for_retry 表示剩余时间不足以等待下一次重试，retry_backoff 表示退避期间到期。无需新增公开响应字段或 gRPC 元数据。回滚时可直接返回 existing_error。

## 6. 验证记录

| 阶段 | 对照和测试结果 |
|---|---|
| 构建入口 | Bash 语法检查通过。用模拟锁、内存和 Cargo 验证了内存不足、仅预检、非法并发参数和构建失败退出码四条路径。未在实际 Linux 主机验证跨仓互斥或 cgroup 读数 |
| Redis 与 RPC | 配置、限流、RPC 默认库测试改动前 150 项通过，改动后 151 项通过，均忽略 7 项。配置和限流关闭默认特性后 70 项通过，3 项忽略。精简 RPC 与日志依赖树未发现 Redis |
| SQL | 四个库的默认组合通过 25 项，无驱动、仅 PostgreSQL、仅 MySQL 分别通过 20 项，仅 SQLite 通过 24 项。每组忽略 2 项。逐组核对两条 SQLx 版本线仅出现所选驱动 |
| RPC 诊断 | 503 fallback 往返保留业务码 28008006、原响应体及重试头。HTTP 到两跳 RPC 集成测试通过，验证内部事件与请求关联、非法原因替换、原始错误不入日志、公开响应不含原因，以及调用返回超时和本地截止时间到期的区分 |
| 生成器 | rozectl 常规测试通过 212 项，过滤的 4 项 Mongo 模板测试单跑全部通过。另从 7 项忽略测试中运行 generated_rpc_project_compiles，覆盖重复更新、Toasty 模型、两种构建和 Clippy。临时示例在同一锁文件下默认 493 个包版本，关闭默认项后 450 个，MongoDB 消失。该样本仅用于比较生成项目的两种模式 |

Windows 单任务三库测试首次运行 1233.1 秒，修改后复用缓存运行 89.8 秒。两次缓存条件不同，且部分本地增量缓存遇到硬链接失败后回退为复制，不能换算为加速率。生成项目首次编译时沙箱启动 protoc 遇到 Windows 错误 623，在沙箱外以离线依赖和临时目录重测通过。未测实际资金服务的 Linux Release 耗时、峰值内存、跨仓缓存命中率及生产链路覆盖率。未修改业务仓库、运行时配置或进程管理器。

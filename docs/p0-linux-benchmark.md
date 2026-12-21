# Linux 资金服务构建与 CLI 解析基准

## 资金服务

2026-12-21 在独立 Linux 构建机测试 stock-funding-rpc，源码为 stock-funding 的 b02d20b。仅在私有副本编译，未发布、未运行服务、未改生产配置。原版与候选使用 Rust 1.98.0、x86_64-unknown-linux-gnu、clang 和 mold。主机 16 个逻辑核，10,706 MiB 内存，无交换分区。

| 指标 | 原版首轮 | 候选首轮 | 目标 |
|---|---:|---:|---:|
| 默认 normal + build 包版本数 | 511 | 416 | 观察项 |
| Release 冷构建 | 1133.32 秒 | 308.58 秒 | ≤900 秒 |
| 修改业务逻辑后的 Release 重建 | 318.82 秒 | 16.13 秒 | ≤30 秒 |
| 冷构建 memory.peak | 4,295,733,248 B | 3,671,416,832 B | ≤4,000,000,000 B |
| 重建 memory.peak | 4,295,229,440 B | 3,245,162,496 B | ≤4,000,000,000 B |
| 冷构建二进制大小 | 78,582,096 B | 64,519,112 B | 观察项 |

以上为组合实测。并发数、内存回收阈值、特性、框架版本和增量选项均有变化，不能单独归因于框架。候选首轮有其他构建短暂并行。冷构建使用空 target，禁用编译缓存，依赖已下载，保留操作系统页缓存。计时不含排队和源码准备。每次在新的用户级 systemd 瞬态服务内运行，CPUQuota=400%、Nice=15、MemoryMax=5G、MemorySwapMax=0。原版 MemoryHigh=4G，候选 3500M。峰值来自整个 cgroup v2 的 memory.peak，包含文件缓存，达到回收阈值会触发内核回收。四次均无 OOM。

### 复测条件

1. 原版使用 Roze 6d1ff885e 和原始锁文件，锁文件 SHA-256 前 16 位为 9fe52a08920caaf1。候选使用 f80bd27f2 加本轮本地依赖改动，锁文件摘要前缀 89038fb2af44a667。框架升级也改变了 async-nats、jsonwebtoken、OpenTelemetry 等版本。先在副本离线生成并核对新锁文件，计时期间只允许 --locked。
2. 候选为 roze-db 和 roze-transaction-sql 关闭默认特性，只打开 mysql。roze-grpc 在运行时关闭默认特性，构建依赖保留 build。roze-mongo 改为可选，字段、初始化和健康检查一起受控，未编入却提供 MongoDB 配置时直接报错。保留支付凭证图片处理所需的 JPEG、WebP 和 Redis。启用前必须确认目标业务是否需要 MongoDB、其他 SQL 后端或 Toasty。
3. 资金服务的二进制从本包库复用 client 和 pb，不再单独声明两个模块。若业务在二进制内为本地 protobuf 类型实现外部 trait，先检查 Rust 孤儿规则。新生成项目通过 package.metadata.roze.shared-rpc-modules 开启复用，旧项目缺少该标志时保留原结构。切回 false 并重新生成可回滚。
4. 候选只给资金服务本包启用 Release 增量编译，保持优化级别和依赖编译方式。构建时 -j 1 改为 -j 4。仅在空闲、可用内存至少 6400 MiB 的构建机上启动，内存紧张时退出。不能把 4 个并行任务直接套用到繁忙的机器上。

~~~toml
[profile.release.package.stock-funding-rpc]
incremental = true
~~~

~~~sh
RUSTC_WRAPPER='' CARGO_TARGET_DIR="$isolated_target" cargo build --release --locked --offline \
  --target x86_64-unknown-linux-gnu -p stock-funding-rpc --bin stock-funding-rpc --timings -j "$jobs"
~~~

增量测试复用该轮的 target，将 src/catalog_reads.rs 中一处内部错误文本临时追加固定标记，随后重建，验证二进制 SHA-256 改变，再恢复源码。未使用无改动构建充当增量结果。测试产物均不可发布。

### 跨仓缓存

以另一个仓库 stock-trading-client-api 预热 sccache 0.20.1。客户端依赖编译后，二进制阶段因主机内存压力中止。原版与候选分别复制同一份依赖缓存，用空 target、独立缓存目录和端口、相同的 -j 4 与 MemoryHigh=3500M 构建资金服务。只接受成功退出且生成二进制的记录。首轮资金服务缓存试验也被内存保护中止，不能据此报告命中率或判定 ≥90% 达标。

对每次成功构建，使用 sccache --show-stats --stats-format json 中 stats.cache_hits.counts 和 stats.cache_misses.counts。分语言汇总后计算 hits / (hits + misses)，另列 Rust 单项，分母为零时无结果。排除不可缓存请求，不能用两个仓库依赖清单的重合率代替。

#### 复测记录

| 样本 | Rust 命中 / 未命中 | C/C++ 命中 / 未命中 | 汇编命中 / 未命中 | 判定 |
|---|---:|---:|---:|---|
| 原版 base-cross | 343 / 212 | 277 / 0 | 151 / 0 | 退出码 -15，排除 |

中断样本运行了 1050.07 秒，另有 110 次不可缓存请求和 6 次编译失败计数。不能将它与成功的冷构建比较，也不能把 C/C++ 和汇编的高命中率当作 Rust 的表现。后续复测沿用同一份交易客户端依赖快照，每轮复制到独立目录，不读前一次资金服务构建写出的缓存。

在单独的交易客户端副本中对齐 Roze 版本、MySQL 驱动、gRPC 构建特性及 chrono、rust_decimal 默认特性后，资金服务 441 条依赖特性记录中有 406 条与该副本相同。仍有 SQLx 宏、迁移、UUID 和图片处理等差异。这是排查线索，不能据此认定缓存达标。涉及业务的特性不能单为提高命中率而移除。

## Logos 与 .api 解析

解析器原本通过 protox 间接使用 logos 0.16.2，本轮直接声明相同版本。只在 rozectl 使用，不进入资金服务的运行时依赖。只要没有真正的注释，扫描函数就借用输入。遇到注释时按跨度复制，保留双引号转义、反引号和换行行为。

在包含 f80bd27f2 历史的仓库执行 `node scripts/bench-api-parser.cjs`。Windows Release 微基准将 f80bd27f2 与候选解析器编入同一个进程，用相同输入交替执行 11 轮并取每次调用的中位耗时。100,000 组确定性伪随机输入的扫描结果和错误文本一致，三组计时输入也比较了完整解析结果。纳秒级数据受主机负载影响。

| 输入 | 注释扫描原版 → 候选 | 完整解析原版 → 候选 |
|---|---:|---:|
| example/user.api，LF，592 B | 2823 → 59 ns | 19.624 → 16.634 µs |
| 添加行注释和块注释，972 B | 3158 → 1512 ns | 22.040 → 19.328 µs |
| 1000 个类型，52,916 B | 136.193 → 87.346 µs | 2.207 → 2.132 ms |

完整解析还包含字段和路由解析。不能把扫描函数的倍率用于整份文件解析或 Rust 编译。rozectl 常规测试 217 项通过，7 项按仓库设置忽略。生成项目的默认构建、无 MongoDB 构建和 Clippy 另行通过。

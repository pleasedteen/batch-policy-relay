# 本地多通道记录转发服务 + 分组规格发布工具

用 TypeScript + Node.js（内置 `node:sqlite`，零原生依赖、零外部服务）实现的三进程系统：

| 进程 | 职责 | 数据文件 |
| --- | --- | --- |
| **receiver（接收端）** | 整包收下，按通道裁决不丢、不重、不乱序 | `data/receiver/receiver.sqlite` |
| **forwarder（转发服务）** | 记录先落盘，按各通道当前规格凑包、投递、重试与重组 | `data/forwarder/forwarder.sqlite` |
| **publisher（发布端）** | 通道/值班组管理，分组分批发布规格、暂停/继续、回退 | `data/publisher/publisher.sqlite` |

三端都只依赖 Node 22 自带能力（`node:http` + `node:sqlite`），可分别独立重启，所有运行状态都在 SQLite 里，进程本身无内存态。

---

## 1. 快速开始

```bash
npm install          # 仅安装 tsx / typescript（安装时间不计入 80 秒验证预算）

npm start            # 一键前台拉起三端，Ctrl-C 一并退出
# 或分别启动：npm run start:receiver / start:forwarder / start:publisher
npm run stop         # 另开终端，按端口停止三端
```

默认端口 `receiver=7101 / forwarder=7102 / publisher=7103`，数据在 `./data/`。
均可通过环境变量覆盖：`RECEIVER_PORT`、`FORWARDER_PORT`、`PUBLISHER_PORT`、`DATA_DIR`、
`FORWARDER_TICK_MS`、`PUBLISHER_TICK_MS`、`MAX_INFLIGHT`。

### 值班操作 CLI

```bash
# 通道归组并登记初始规格（幂等，初始规格会同步到转发服务）
npm run cli -- register <channel> <group> [batchSize]

npm run cli -- groups                       # 查看组与暂停状态
npm run cli -- send <channel> <payload>     # 写一条记录（先落盘）
npm run cli -- send-many <channel> <n>      # 写 n 条记录
npm run cli -- flush <channel>              # 手动发出不足一包的尾部记录

# 按组发布一批规格（同组内排队，逐项切换）
npm run cli -- publish <group> <channel=size> [channel=size ...] [--note 文本]
npm run cli -- pause <group> [原因]          # 只拦未启动批次，记录照常收发
npm run cli -- resume <group>
npm run cli -- progress [batchId]           # 查批次进度（不带 id 显示最近批次）
npm run cli -- rollback <group>             # 组内各通道回到各自最近一次发布前规格

npm run cli -- stats                        # 三端状态总览
npm run cli -- receiver-dump [channel]      # 接收端实际收下的记录

# 按通道切换接收端（迁移）：把指定通道从旧接收端迁到新接收端，全程不中断其他通道
# 先另起一个新接收端实例（独立数据目录/端口，例如 7104）：
RECEIVER_PORT=7104 DATA_DIR=./data-receiver-new npm run start:receiver
# 值班入口（--from 可省略，缺省取转发端该通道当前路由）：
npm run cli -- migrate <channel> --to <host:port> [--from <host:port>] [--wait-ms 120000]
npm run cli -- migrate-status [channel]     # 迁移阶段、复制规模与七项核对明细
```

迁移命令会在转发端创建一条**持久化迁移状态机**并轮询到终态，成功时打印逐项核对报告
（原包键、序号边界、规格版本、负载归属、摘要）；轮询期间转发端重启也会自动重连等待。

---

## 2. 一键验证（含故障夹具）

```bash
npm run verify            # 三端全量语义 + 阶段 7 迁移冒烟：7 个阶段、50 项断言
npm run verify:migrate    # 按通道迁移专项：独立双接收端，6 个场景、55 项断言（约 16s）
```

两条命令都在**独立临时目录与动态/独立端口**上拉起所需进程，预算 80 秒
（依赖安装时间另计）跑完并输出可读结果，结束自动回收进程。数据与日志保留在输出的临时目录里。

`npm run verify` 的阶段表：

| 阶段 | 夹具 / 场景 | 验证的保证 |
| --- | --- | --- |
| 1 基础语义 | 写 7 条（两整包+尾部），手动 flush | 先落盘、凑满一包才发、尾部手动发、不丢不重不乱序 |
| 2 暂停/继续 | 暂停后发布批次、暂停期间持续写记录 | 暂停只拦未启动批次；转发服务接收与投递不受影响；恢复后批次继续 |
| 3 ACK 迟到+宕机切换 | ACK 黑洞 + 接收端停机，停机中切规格 | 旧包确认不到也能切规格；旧在途包作废并按新规格重组；其他通道不断流；恢复后全部收敛 |
| 4 三端独立重启 | 依次重启 forwarder / publisher / receiver | 恢复后继续投递、继续发布；在途重试收敛；历史不丢 |
| 5 回退 | 对已多次切换的组执行回退 | 各通道回到各自最近一次发布前规格，回退后投递正常 |
| 6 有界性 | 600 条已收历史 + 1200/2400 条积压、带积压重启 | 续传位置检查走覆盖索引、常数级耗时，不随历史/积压线性增长 |
| 7 通道迁移 | 第二接收端(8105) + 迁移 8 条通道 + 旧端迟到探针 + 新端重启 | 历史原包键/边界/规格/负载完整复制；旧端围栏 409；路由切换；新端重启历史仍在 |

输出末尾是逐条 `✅/❌` 报告，例如：

```
✅ 旧在途包被作废为 superseded 并按新规格重组  (size=2, superseded=1, inflight=1)
✅ 续传探测耗时不随积压量级线性增长（300→2400 条同阶）  (300条=80.6us, 2400条=72.9us)
结果: 50/50 通过，耗时 12.4s（预算 80s）
```

`npm run verify:migrate`（也可用别名 `npm run verify:migration` / `npm run migrate-check`）
用**值班 CLI 子进程**驱动真实迁移入口，在动态端口上拉起旧接收端(独立库)、新接收端(独立库)与转发端，
覆盖更完整的迁移故障矩阵：

| 场景 | 夹具 / 场景 | 验证的保证 |
| --- | --- | --- |
| m1 全量迁移 | v1/v2 共 13 条历史 + 通道级黑洞制造 3 个在途包 + 迁移中再写 2 条 | 复制 5 原包/13 记录；交接只作废交接瞬间全部在途包（4 个，随窗口规模）；不等旧 ACK；新端按当前规格续投到 20 条；3 个迟到旧包在旧端全部 409，旧端入账停在 13；`other` 通道全程 14→16 条走旧端 |
| m2 新端重启 | 迁移中 SIGKILL 新接收端再同库重启 | 导入按原包键幂等续跑，迁移完成；重启后 m1 的 20 条历史仍在 |
| m3 旧端重启 | 迁移停在 fencing 窗口时 SIGKILL 旧接收端再同库重启 | 围栏持久化、围栏事务与最终复制可续；重启后迟到探针仍 409；m1 旧围栏也仍生效 |
| m4 转发端重启 | 迁移 copying 阶段 SIGKILL 转发端再同库重启 | `migrations`/路由/包状态全在 SQLite，管理器启动即恢复；CLI 轮询自动重连并等到 done |
| m5 复制中并发 | 阶段门延迟撑开复制窗口，期间向同一通道写 6 条 | 复制历史时旧端照常收包（4→10），围栏边界 10，窗口内新记录被完整复制核对 |
| 全局终检 | 5 个迁移台账 + 各端计数 + 路由 + 残留 + 计时 | 5/5 done+verified；新端 m1=20/m2=6/m3=7/m4=5/m5=10；旧端冻结在各自边界、`other`=16；转发端零残留；总耗时 < 80s |

最近一次实测：`结果: 55/55 通过，耗时 15.2s（预算 80s）`（连续多次运行稳定）。

> 故障夹具也可手工驱动：`POST /debug/blackhole {"on":true}` 让转发端投递全部强制失败
>（模拟 ACK 黑洞），`{"on":false}` 立即重置退避并续投；
> `POST /debug/channel-blackhole {"channel":"<ch>","on":true}` 只卡住单个通道，
> 用于在不影响其他通道的前提下确定性制造该通道在途包。

---

## 3. 关键语义与设计保证

### 3.1 不丢、不重、顺序与输入一致

- **先落盘**：记录入口在一个 SQLite 事务里分配通道内全局连续 `seq` 并落库，才返回成功。
  `seq` 来自只增不减的 `seq_counters` 表——记录会随 ACK 清理，但计数器永不回退，重启也不重号。
- **整包原子裁决（接收端）**：每个包有全局唯一 `packetKey`。接收端维护每通道连续**水位**：
  - 首 `seq = 水位+1` 的包立即整包收下并推进水位；
  - 落在水位之后的乱序包先整包落库**缓冲**，等前序补齐后按序连收（`drain`）；
  - 重复/重试包按 `packetKey` 幂等，绝不重复收下；
  - 重组产生的新包若与已收区间重叠，只合并水位之后的缺失尾段。
- 因此每通道记录**不丢、不重，且顺序与输入一致**。

### 3.2 凑包、尾部与滑动窗口

- 转发端按通道当前 `batchSize` 组包；不足一包的尾部**不自动发**，由值班人员 `flush` 手动发出。
- 每通道最多 `MAX_INFLIGHT`（默认 4，验证用 8）个在途包，构成滑动窗口。
- 在途包投递失败按轻量指数退避重试（100ms 起、上限 1s）；故障恢复时 `rearmInflight`
  立即清零退避与失败计数，秒级续投。

### 3.3 规格切换、重组与迟到的 ACK

- 切换规格是转发端的一个事务：更新规格版本，并把该通道**所有在途旧包置 `superseded`**；
  已 `acked` 的包保持原样。
- 下一节拍起，作废包占用的记录按新规格**重新组包**（组包查询只排除仍 `inflight` 的占用）。
- ACK 协议按**单包**确认：接收端回报该 `packetKey` 是否被完整收下（`packetAccepted`），
  发送端只据此把这一个包置 `acked`，绝不因一个全局水位数字误判未确认的包。
- 发送端水位 = 从当前水位起、第一个仍在途包之前的连续确认位置，正确处理**乱序确认**。
- 于是“接收端在线但旧包 ACK 迟迟不到”时规格照样切换，其他通道照常投递。

### 3.4 暂停 / 继续 / 回退

- 暂停标记只存在于发布端。调度器对**暂停组**只拦住尚未启动的批次；已在切换中的单项继续完成。
  转发服务对暂停无感知，记录接收与投递完全不受影响。
- 发布是**批次**：同组批次排队，逐项驱动；单项失败自动回到 pending 重试，崩溃在 `switching`
  中途的单项重启后回到 pending 重新驱动。
- 每次成功发布都留一个**回退点**（记录该通道发布前的 `batchSize`）；回退即生成回退批次，
  把各通道切回各自最近一次发布前规格，成功后消费该回退点。

### 3.5 重启恢复

三端状态全部在 SQLite（WAL），进程无内存态：

- 转发端重启：未 ACK 的记录与在途/作废包都在盘上，后台循环从数据库恢复续传位置；
- 发布端重启：恢复 `switching` 半成品，批次继续驱动，并对转发端做初始规格对账；
- 接收端重启：水位、已收记录、缓冲包全部持久化，重复投递幂等。

### 3.6 有界性（不随历史/积压线性增长）

续传位置的确定只依赖**窗口大小**而非历史总量：

- 组包探测 `records (channel, seq)` 走**覆盖索引**，`LIMIT batchSize` 只取窗口内的几条，
  并用相关子查询排除在途占用，扫描量与在途窗口同阶；
- 到期在途包探测走 `packets(state, next_send_at)` 复合索引；
- 接收端连收缓冲包每次只取 `firstSeq` 最小的一个，不接续即停，循环次数只与本次连收包数有关。

验证在 300 与 2400 条两种积压下实测同一探测耗时同阶（约 70–80μs），且带 1200 条积压重启
300–400ms 内就绪。`EXPLAIN QUERY PLAN` 可通过 `GET /debug/plans` 查看。

### 3.7 按通道迁移接收端（不停机切换入口）

值班需要把**指定通道**的接收端从旧实例切到新实例（换机器/换盘/扩容）时，用
`npm run cli -- migrate <channel> --to host:port` 驱动转发端内的持久化迁移状态机
（`src/forwarder/migration.ts`，台账在转发库 `migrations` 表，通道路由在 `channel_routes` 表）：

1. **复制历史（`copying`）**：迁移管理器按键集游标（`firstSeq, packetKey`）分页拉取旧端
   `GET /migrate/export` 的**已完整收下**原包——`packetKey`、`specVersion`、`firstSeq/lastSeq/seqs`
   与每条记录的负载、负载归属包键全部原样保留——逐页 `POST /migrate/import` 到新端。
   导入按原包键 `INSERT OR IGNORE` 幂等，整页可重放。**此阶段旧端 `/packets` 照常收包**，
   转发端记录入口与其他通道投递完全不受影响。
2. **旧端围栏（`fencing`）**：调旧端 `POST /migrate/fence`，在旧端库 `channel_fences` 表
   持久化该通道围栏并在同一事务读回交接边界（水位/已收条数/包数）。此后旧端 `/packets`
   对该通道**一律返回 409 `channel_fenced`**（含未知新包与旧包重试），交接后的迟到包绝不能在旧端入账；
   围栏随旧端重启依然生效。
3. **最终复制（`final_copy`）**：旧端已冻结，再跑一轮完整键集复制，补齐围栏前后的尾差；
   与第一轮一样幂等。
4. **原子交接（`switching`）**：转发端**一个 SQLite 事务**内完成三件事——
   该通道 `channel_routes` 指向新端（epoch+1）、把该通道所有 `inflight` 旧包置 `superseded`、
   迁移行进入 `verifying`。停投 UPDATE 只触及该通道在途窗口内的包（默认 ≤ `MAX_INFLIGHT`），
   **工作量只随在途包规模变化，与已收历史/积压总量无关**；交接**不等任何旧包 ACK**。
5. **有序续投与核对（`verifying`）**：管理器主动 `force` 组出不足一包的尾部，SenderLoop 按
   通道**当前规格**把未收记录重新组包投给新端（与 3.3 的重组/重叠裁决同一套机制），
   收敛（盘上无水位之上记录、无在途包）后拉取新旧两端 `GET /migrate/manifest` 做七项核对：
   `source_fence_active`、`source_sequence_boundary`、
   `original_packet_keys_and_boundaries`、`payload_ownership_matches`、
   `target_full_history_contiguous`、`tail_redelivered_at_current_spec`、`history_digest_match`
   （含 SHA-256 摘要）。全过才置 `done + verified=1`，否则 `failed` 并留下明细。

关键保证与恢复：

- **新端完整历史可查**：复制保留全部原包键与规格版本（迁移前 v1/v2 多版本留痕不丢）；
  交接后的续投包携带转发端当前规格版本；新端最终 `accepted` 恰为 `1..N` 连续前缀
  （`N = seq_counters.next_seq-1`，即该通道有史以来写入的最后序号）。
- **迟到包隔离**：围栏在旧端持久化，任何交接后到达旧端的包（含在途重试）都被拒绝且不写库；
  转发端交接后只向新端投递，旧在途包已作废重组，不会再依赖旧端 ACK。
- **三端重启续跑**：迁移阶段、复制进度、围栏结果、交接作废数、核对明细全部在 SQLite；
  转发端重启后 `MigrationManager.start()` 立即从最早的未完成行继续（复制/导入/围栏/核对均幂等）；
  旧端重启后围栏与已收历史在库；新端重启后已导入快照在库、重放不重。CLI 轮询迁移状态时
  对转发端连接失败只重试不退出，因此“迁移中重启转发端”时值班命令仍能等到终态。
- **通道隔离**：路由、围栏、作废、故障夹具都按 `channel` 维度生效；迁移 `m1` 期间同进程的
  `other` 通道照常落盘、凑包、投递到原接收端（`verify:migrate` 场景 m1/m6 断言）。
- 迁移是**单向交接**：旧端对该通道永久围栏；若要再次迁移（如新端 → 更新的端），
  对当前承载端发起新的 `migrate` 即可，`--from` 缺省取该通道当前路由。

---

## 4. HTTP 接口一览

**forwarder（默认 7102）**

- `POST /channels/register` `{channel, batchSize}` 幂等登记通道初始规格
- `POST /channels/:channel/records` `{payload}` / `.../records/bulk` `{payloads[]}` 记录先落盘
- `POST /channels/:channel/spec` `{batchSize}` 切换规格并作废旧在途包
- `POST /channels/:channel/flush` 手动发出尾部
- `GET /stats`、`GET /channels`（含每通道当前 `route`）、`GET /routes`、`GET /health`
- `GET /channels/:channel/pending`、`GET /channels/:channel/inflight-packets`（在途包+完整记录，迟到探针用）
- **迁移**：`POST /migrations` `{channel, target:"host:port"|{host,port}, source?}` 创建迁移；
  `GET /migrations?channel=`、`GET /migrations/:key`（含阶段与 `verifyDetail` 七项核对）、
  `POST /migrations/:key/kick`
- `GET /debug/plans`、`GET /debug/bench/:channel`、`POST /debug/blackhole`、
  `POST /debug/channel-blackhole` `{channel,on}`（单通道投递故障夹具）、
  `POST /debug/migration/fixture` `{phaseDelayMs}`（迁移重启夹具用延迟门）

**receiver（默认 7101；迁移时新端是同入口的第二实例，独立 `DATA_DIR` + 端口）**

- `POST /packets` 整包投递（幂等），返回 `{duplicate, newlyAccepted, watermark, packetAccepted}`；
  通道已围栏时返回 `409 {code:"channel_fenced", fenced:true, migrationKey}` 且不写库
- `GET /stats`、`GET /dump`、`GET /packets`、`GET /health`
- **迁移**：`POST /migrate/fence` `{channel,migrationKey}` 旧端持久化围栏并回报交接边界；
  `GET /migrate/export?channel=&cursorFirstSeq=&cursorPacketKey=&limit=` 键集分页导出已收原包；
  `POST /migrate/import` `{migrationKey,channel,packets[]}` 新端按原包键幂等导入快照；
  `GET /migrate/manifest?channel=` 完整核对清单（原包元数据+权威记录+围栏状态）；
  `GET /migrate/status?channel=`

**publisher（默认 7103）**

- `POST /channels`、`GET /channels`、`GET /groups`
- `POST /groups/:group/publish|rollback|pause|resume`
- `GET /batches`、`GET /batches/:id/progress`、`GET /health`

---

## 5. 目录结构

```
src/
  common/      配置（含端点解析）、HTTP 路由与客户端、共享类型
  receiver/    接收端：整包裁决、水位、乱序缓冲、迁移围栏/历史导出/快照导入/核对清单
  forwarder/   转发服务：落盘、组包、投递重试、规格切换重组、按通道路由
               migration.ts  按通道迁移状态机：复制→围栏→终复制→原子交接→续投→七项核对
  publisher/   发布端：组/批次状态机、暂停继续、回退点
  cli/         值班操作 CLI（register/publish/send/stats/migrate/migrate-status …）
scripts/
  dev-up.ts / dev-down.ts   本地一键启停
  verify.ts                 一键验证（7 阶段 50 项断言，含迁移冒烟）
  migrate-check.ts          迁移专项一键核对（6 场景 55 项断言，含三端重启夹具）
  harness.ts                验证用进程管理、动态端口与等待工具
```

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
npm run cli -- doctor [--wait 秒]           # 一条命令核对版本/批次进度/回退结果（不一致退出码非 0）

npm run cli -- stats                        # 三端状态总览
npm run cli -- receiver-dump [channel]      # 接收端实际收下的记录
```

---

## 2. 一键验证（含故障夹具）

```bash
npm run verify
```

一条命令在**独立临时目录与端口**上拉起三端，约 16 秒（预算 80 秒，依赖安装时间另计）跑完
7 个阶段、70 项断言并输出可读结果，结束自动回收进程。数据与三端日志保留在输出的临时目录里。

| 阶段 | 夹具 / 场景 | 验证的保证 |
| --- | --- | --- |
| 1 基础语义 | 写 7 条（两整包+尾部），手动 flush | 先落盘、凑满一包才发、尾部手动发、不丢不重不乱序 |
| 2 暂停/继续 | 暂停后发布批次、暂停期间持续写记录 | 暂停只拦未启动批次；转发服务接收与投递不受影响；恢复后批次继续 |
| 3 ACK 迟到+宕机切换 | ACK 黑洞 + 接收端停机，停机中切规格 | 旧包确认不到也能切规格；旧在途包作废并按新规格重组；其他通道不断流；恢复后全部收敛 |
| 4 三端独立重启 | 依次重启 forwarder / publisher / receiver | 恢复后继续投递、继续发布；在途重试收敛；历史不丢 |
| 5 回退 | 对已多次切换的组执行回退 | 各通道回到各自最近一次发布前规格，回退后投递正常 |
| 6 有界性 | 600 条已收历史 + 1200/2400 条积压、带积压重启 | 续传位置检查走覆盖索引、常数级耗时，不随历史/积压线性增长 |
| 7 崩溃窗口幂等 | 规格在转发端生效后、发布端记账前硬退出（exit 42），重启后立即提交回退 | 重试接着完成原操作；规格版本只推进一次；回退点只记录/消费一次；同组回退严格排队、按前序发布实际切换恢复切换前规格；恢复后版本一致、后续批次可推进；`doctor` 一条命令核对 |

输出末尾是逐条 `✅/❌` 报告，例如：

```
✅ 旧在途包被作废为 superseded 并按新规格重组  (size=2, superseded=1, inflight=1)
✅ 续传探测耗时不随积压量级线性增长（300→2400 条同阶）  (300条=80.6us, 2400条=72.9us)
结果: 41/41 通过，耗时 10.5s（预算 80s）
```

> 故障夹具也可手工驱动：`POST /debug/blackhole {"on":true}` 让转发端投递全部强制失败
>（模拟 ACK 黑洞），`{"on":false}` 立即重置退避并续投。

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
- 发布是**批次**：同组批次严格按 id 排队（同组 FIFO），逐项驱动；单项失败自动回到 pending 重试，
  崩溃在 `switching` 中途的单项重启后回到 pending 重新驱动。
- 每个单项带一个稳定 **幂等键 `opKey`**（`pub:b<批次>:<通道>` / `rb:b<批次>:<通道>`）。
  转发端在 `spec_ops` 表按 `opKey` 去重：同一操作的崩溃重试直接回放首次结果，
  **规格版本只推进一次、在途旧包只作废一次**；同 key 携带不同参数会被显式拒绝。
- 发布端单项记账（回退点 + 通道版本/规格 + 完成标记）是一个带 `completed` 守卫的单事务。
  “转发端已生效、发布端还没记完就重启”时，重试只补齐记账：**回退点只记录一次（发布）、
  只消费一次（回退），本地版本与转发端实际版本对齐一次**，恢复后发布端进度与转发端实际版本一致。
- **回退批次延迟物化**：提交回退时只登记批次并排到同组队尾，此刻不展开单项；
  等它成为同组最早的活动批次（前序发布已实际切换完成）时，才按当时的回退点与通道实际规格物化。
  因此重启后立即提交的回退也严格按同组顺序排队，并据前序发布**实际**切换的通道，
  恢复各通道切换前在转发端实际生效的规格；没有回退点或当前已是发布前规格的通道自动跳过。
- 每次成功发布都留一个**回退点**（记录该通道发布前的 `batchSize`）；回退成功后消费该回退点。

### 3.5 重启恢复

三端状态全部在 SQLite（WAL），进程无内存态（故障夹具的内存开关重启即自动解除）：

- 转发端重启：未 ACK 的记录与在途/作废包、`spec_ops` 幂等记录都在盘上，后台循环从数据库恢复续传位置；
- 发布端重启：恢复 `switching` 半成品，批次继续驱动，并对转发端做初始规格对账；
  老版本数据库自动迁移补齐 `op_key` / `completed` / `materialized` 列与唯一索引；
- 接收端重启：水位、已收记录、缓冲包全部持久化，重复投递幂等。

### 3.6 有界性（不随历史/积压线性增长）

续传位置的确定只依赖**窗口大小**而非历史总量：

- 组包探测 `records (channel, seq)` 走**覆盖索引**，`LIMIT batchSize` 只取窗口内的几条，
  并用相关子查询排除在途占用，扫描量与在途窗口同阶；
- 到期在途包探测走 `packets(state, next_send_at)` 复合索引；
- 接收端连收缓冲包每次只取 `firstSeq` 最小的一个，不接续即停，循环次数只与本次连收包数有关。

验证在 300 与 2400 条两种积压下实测同一探测耗时同阶（约 70–80μs），且带 1200 条积压重启
300–400ms 内就绪。`EXPLAIN QUERY PLAN` 可通过 `GET /debug/plans` 查看。

---

## 4. HTTP 接口一览

**forwarder（默认 7102）**

- `POST /channels/register` `{channel, batchSize}` 幂等登记通道初始规格
- `POST /channels/:channel/records` `{payload}` / `.../records/bulk` `{payloads[]}` 记录先落盘
- `POST /channels/:channel/spec` `{batchSize, opKey?}` 切换规格并作废旧在途包；带 `opKey` 时按操作幂等（重试回放、版本只推进一次），返回额外的 `replayed`
- `POST /channels/:channel/flush` 手动发出尾部
- `GET /stats`、`GET /channels`、`GET /channels/:channel/pending`
- `GET /debug/plans`、`GET /debug/bench/:channel`、`POST /debug/blackhole`

**receiver（默认 7101）**

- `POST /packets` 整包投递（幂等），返回 `{duplicate, newlyAccepted, watermark, packetAccepted}`
- `GET /stats`、`GET /dump`、`GET /packets`、`GET /health`

**publisher（默认 7103）**

- `POST /channels`、`GET /channels`、`GET /groups`
- `POST /groups/:group/publish|rollback|pause|resume`
- `GET /batches`、`GET /batches/:id/progress`、`GET /rollback-points`、`GET /health`
- 故障夹具（验证/演练，纯内存态、重启自动解除）：
  `POST /debug/fault {"crashAfterSpecChannel":"ch"}` 在该通道规格生效后硬退出（exit 42）；
  `{"holdAfterBatchId":N}` 在批次 N 结束后冻结调度；`{}`/`{"reset":true}` 解除；`GET /debug/fault` 查询

### 4.1 一条命令核对（doctor）

```bash
npm run cli -- doctor            # 立即核对一轮；全部一致退出 0，否则退出 2
npm run cli -- doctor --wait 30  # 未收敛时轮询等待最多 30 秒
```

并行拉取发布端、转发端事实，输出并裁决三类一致性：

1. **版本对齐**：每个通道发布端 `cur_version/batch_size` 必须等于转发端实际 `specVersion/batchSize`；
2. **批次进度**：最近批次的状态与单项完成数，无 `failed` 批次、完成数不超总数；
3. **回退结果**：未消费回退点只指向“发布前规格”，当前规格等于回退点规格时该点理应已消费（无悬挂点）。

任一端不可用或任一项不一致，退出码非 0，便于脚本/值班快速判定。

---

## 5. 目录结构

```
src/
  common/      配置、HTTP 路由与客户端、共享类型
  receiver/    接收端：整包裁决、水位、乱序缓冲
  forwarder/   转发服务：落盘、组包、投递重试、规格切换重组
  publisher/   发布端：组/批次状态机、暂停继续、回退点、幂等恢复与故障夹具
  cli/         值班操作 CLI（含 doctor 核对命令）
scripts/
  dev-up.ts / dev-down.ts   本地一键启停
  verify.ts                 一键验证（7 阶段 70 项断言）
  harness.ts                验证用进程管理与等待工具
```

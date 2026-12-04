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

# 接收端扩容：把指定通道在线迁到另一个本地接收实例（自动 fence -> seed -> 切路由 -> done）
npm run cli -- migrate <channel> <targetPort> [targetId]
npm run cli -- migrate-resume <migrationId>   # 交接途中任一端重启后，幂等续跑同一迁移单
npm run cli -- routes                       # 各通道生效接收路由与迁移单
```

> 迁移目标是另起的一个接收端进程（可用 `RECEIVER_INSTANCE_NAME=receiver-b RECEIVER_PORT=7104 npm run start:receiver`
> 让它使用独立数据目录）；`migrate` 只改这一个通道的路由，其他通道仍走原接收端。

---

## 2. 一键验证（含故障夹具）

```bash
npm run verify
```

一条命令在**独立临时目录与端口**上拉起三端，约 10 秒（预算 80 秒，依赖安装时间另计）跑完
6 个阶段、41 项断言并输出可读结果，结束自动回收进程。数据与三端日志保留在输出的临时目录里。

| 阶段 | 夹具 / 场景 | 验证的保证 |
| --- | --- | --- |
| 1 基础语义 | 写 7 条（两整包+尾部），手动 flush | 先落盘、凑满一包才发、尾部手动发、不丢不重不乱序 |
| 2 暂停/继续 | 暂停后发布批次、暂停期间持续写记录 | 暂停只拦未启动批次；转发服务接收与投递不受影响；恢复后批次继续 |
| 3 ACK 迟到+宕机切换 | ACK 黑洞 + 接收端停机，停机中切规格 | 旧包确认不到也能切规格；旧在途包作废并按新规格重组；其他通道不断流；恢复后全部收敛 |
| 4 三端独立重启 | 依次重启 forwarder / publisher / receiver | 恢复后继续投递、继续发布；在途重试收敛；历史不丢 |
| 5 回退 | 对已多次切换的组执行回退 | 各通道回到各自最近一次发布前规格，回退后投递正常 |
| 6 有界性 | 600 条已收历史 + 1200/2400 条积压、带积压重启 | 续传位置检查走覆盖索引、常数级耗时，不随历史/积压线性增长 |

输出末尾是逐条 `✅/❌` 报告，例如：

```
✅ 旧在途包被作废为 superseded 并按新规格重组  (size=2, superseded=1, inflight=1)
✅ 续传探测耗时不随积压量级线性增长（300→2400 条同阶）  (300条=80.6us, 2400条=72.9us)
结果: 41/41 通过，耗时 10.5s（预算 80s）
```

> 故障夹具也可手工驱动：`POST /debug/blackhole {"on":true}` 让转发端投递全部强制失败
>（模拟 ACK 黑洞），`{"on":false}` 立即重置退避并续投。

### 2.1 通道在线迁移一键验证（80 秒预算）

```bash
npm run verify:migration
```

一条**纯本地离线命令**在独立临时目录与端口上拉起**原端 A（:8411）、目标端 B（:8412，
独立 SQLite 目录 `receiver-b`）、转发端 F（:8413）**，约 3 秒跑完 35 项断言，结束自动回收进程。
输出包含**目标端就绪前 / 就绪后切流前 / 切流后三张路由快照**、逐条故障与重启结果，
以及**两端实收区间**。覆盖的交接语义：

| 场景 / 夹具 | 验证的保证 |
| --- | --- |
| 目标 B 未启动时建迁移单、B 就绪后才切流 | 目标端就绪前后路由都在 A；A 照常整包收包 |
| A 对 `mig` 开启 `POST /debug/ack-drop`（实收落盘后销毁连接、扣住 ACK） | A 实收 `[1..9]` 而 F 的 ACK 水位停在 0；fence 边界仍取 A 自身水位 `cutSeq=9`，确认被扣也能交接 |
| 交接期间写入 `mig 10..12` | 新记录继续在 F 先落盘；旧路由投递被 A 栅栏 409，包保持 inflight 不丢 |
| fence 后重启 A、seed 后重启 B、seed 阶段重启 F | 栅栏/播种/迁移单全部持久化；同 migrationId 重放幂等返回 `cutSeq=9`；`advance` 续跑完成切流 |
| 切流后灌 `mig 13..18`，并对 A 重放旧包与迟到新区间包 | B 从 `[10]` 承接，A 区间恒为 `[1..9]`；迟到旧请求一律 `409 CHANNEL_MIGRATED` 不入 A 账 |
| 未迁移通道 `peer` 全程灌 16 条 | 路由始终默认指向 A，投递进度与 ACK 推进不受迁移影响 |
| 终态合并裁决 | A `[1..9]` + B `[10..18]` 合并为连续 `[1..18]`，不丢不重、区间零重叠；F 两通道水位收敛、无在途积压 |

输出末尾例如：

```
◆ 路由快照【目标端就绪前（B 进程未拉起）】 目标 B recv-b:8412 healthy=false
    mig   -> default:8411 (默认路由) 迁移阶段=created cutSeq=-
◆ 路由快照【目标端就绪后、切流前】 目标 B recv-b:8412 healthy=true
    mig   -> default:8411 (默认路由) 迁移阶段=created cutSeq=-
◆ 路由快照【切流后（迁移完成）】 目标 B recv-b:8412 healthy=true
    mig   -> recv-b:8412 (显式路由 epoch=1) 迁移阶段=done cutSeq=9
  ┌─ 交接边界实收区间（通道 mig）
  │ 原端 A :8411 权属=fenced-out(cutSeq=9)：实收 9 条，区间 [1..9]
  │ 新端 B :8412 权属=seeded-target(播种水位=9, 当前水位=18)：实收 9 条，区间 [10..18]
  └─ 合并区间 [1..18]，共 18 条
结果: 35/35 通过，耗时 2.9s（预算 80s）
```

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

### 3.7 通道在线迁移（接收端扩容，逐通道切流）

扩容时可把**指定通道**从原接收实例 A 在线迁到同机另一个接收实例 B；路由是转发端
`receiver_routes` 表里的**每通道**条目，没有条目时走 `RECEIVER_PORT` 默认接收端，
因此其他通道的路由、窗口与投递进度完全不受影响。

迁移是一条全部落盘的状态机（`migrations` 表，阶段 `created → fenced → seeded → routed → done`），
由转发端 `MigrationManager` 驱动，每一步幂等，任一端重启后重放该步或 `POST /migrations/:id/advance`
即可续跑：

1. **建单（不切流）**：`POST /channels/:ch/migrate {to:{id,port}}` 登记目标实例并建迁移单。
   路由不变，目标端就绪前后 A 都照常整包收包；交接期间新记录仍在转发端先落盘。
2. **源端栅栏 + 拍边界**：`POST /migrations/:id/fence` 调 A 的 `POST /migrate/fence`，
   在**一个 SQLite 事务**里把该通道权属置 `fenced-out`，并拍下 A 自己的连续实收水位
   `cutSeq = channel_state.watermark`。边界只认接收端实收，**不看转发端 ACK 水位**——
   即使 A 实收后确认被黑洞/`ack-drop` 夹具扣住、转发端水位还停在 0，也能正常交接。
   同一 `migrationId` 重放（含 A 重启后）返回同一边界（`reused=true`）。
3. **目标端播种**：`POST /migrations/:id/seed` 调 B 的 `POST /migrate/seed {cutSeq}`，
   把 B 的通道水位单调置到 `max(当前, cutSeq)`。B 是全新实例时即从 `cutSeq+1` 开始承接；
   之后旧包（seq 与 `[1..cutSeq]` 重叠）按 3.1 的重叠合并规则只补缺失尾段，
   `INSERT OR IGNORE` + 水位过滤保证不重复入账。
4. **原子切路由**：`POST /migrations/:id/switch` 在一个事务里把 `receiver_routes` 该通道
   指向 B（带 epoch），并 `rearmInflightForChannel` 让该通道全部在途包立即到期、按新路由续投。
   发送循环对 A 栅栏返回的 `409 CHANNEL_MIGRATED` 有专门处理：路由已切则同包立即改投 B，
   路由未切（fence/switch 窗口）则 120ms 短退避等待，不按普通故障拉长退避、不丢包。
5. **收尾**：`complete` 置 `done`。值班也可直接 `npm run cli -- migrate <ch> <port> [id]`
   一次跑完 1→4；重启后续跑同一迁移单即可。

**栅栏保证**：A 的 `channel_ownership` 持久化 `fenced-out` 后，`/packets` 在任何入账逻辑之前
先检查权属并抛 `409 CHANNEL_MIGRATED`——交接后迟到的旧包重试、切换前在途请求的延迟到达、
甚至指向 A 的迟到新区间请求，都不能在原端入账；A 的 `accepted/packets` 原样保留（已收整包留痕）。
由于 Node 单线程 + 每个入账/栅栏都是同步 SQLite 事务，栅栏与在途入账的先后是确定的：
先提交者生效，边界 `cutSeq` 与实际入账区间严格一致。

**合并不变量**：A 持有 `seq ≤ cutSeq` 的连续实收前缀（及其缓冲整包留痕），
B 持有 `seq > cutSeq` 的新记录；两端按 seq 拼接即与输入一致的全局顺序，不丢、不重、区间不重叠。
转发端单包 ACK 与水位重算逻辑不变，旧包在 B 上以重叠幂等方式 `packetAccepted=true` 确认后，
转发端水位照样连续推进、清理已确认记录。

> 多实例启动：给第二个接收端独立的 `RECEIVER_PORT` 与 `RECEIVER_INSTANCE_NAME`
>（后者决定 `DATA_DIR/<name>/<name>.sqlite`），例如
> `RECEIVER_PORT=7104 RECEIVER_INSTANCE_NAME=receiver-b npm run start:receiver`。
> 验证脚本 `scripts/verify-migration.ts` 用同样的环境约定在 8411/8412/8413 上隔离运行。

---

## 4. HTTP 接口一览

**forwarder（默认 7102）**

- `POST /channels/register` `{channel, batchSize}` 幂等登记通道初始规格
- `POST /channels/:channel/records` `{payload}` / `.../records/bulk` `{payloads[]}` 记录先落盘
- `POST /channels/:channel/spec` `{batchSize}` 切换规格并作废旧在途包
- `POST /channels/:channel/flush` 手动发出尾部
- `POST /channels/:channel/migrate` `{to:{id,port,label?}}` 发起通道在线迁移（只建单不切流）
- `POST /migrations/:id/fence|seed|switch|complete|advance` 迁移状态机步骤（均幂等，`advance` 一次跑完剩余步骤）
- `POST /receivers` `{id,port,label?}` 登记本地接收实例；`GET /routes` 生效路由 + 实例 + 迁移单
- `GET /stats`、`GET /channels`、`GET /channels/:channel/pending`
- `GET /debug/plans`、`GET /debug/bench/:channel`、`POST /debug/blackhole`

**receiver（默认 7101；多实例用 `RECEIVER_PORT` + `RECEIVER_INSTANCE_NAME` 隔离）**

- `POST /packets` 整包投递（幂等），返回 `{duplicate, newlyAccepted, watermark, packetAccepted}`；
  通道已迁出本实例时返回 `409 {code:'CHANNEL_MIGRATED'}` 且不入账
- `POST /migrate/fence` `{migrationId,epoch,channel,targetId?,targetPort?}` 源端拍边界并封闭（幂等）
- `POST /migrate/seed` `{migrationId,epoch,channel,cutSeq,sourceId?,sourcePort?}` 目标端按边界播种（幂等单调）
- `GET /migration/boundary?channel=`、`GET /migrations` 实收边界与权属记录
- `POST /debug/ack-drop` `{on,channel?}` 故障夹具：实收落盘后销毁连接扣住 ACK；`GET /debug/fixtures` 计数
- `GET /stats`、`GET /dump`、`GET /packets`、`GET /health`

**publisher（默认 7103）**

- `POST /channels`、`GET /channels`、`GET /groups`
- `POST /groups/:group/publish|rollback|pause|resume`
- `GET /batches`、`GET /batches/:id/progress`、`GET /health`

---

## 5. 目录结构

```
src/
  common/      配置、HTTP 路由与客户端、共享类型
  receiver/    接收端：整包裁决、水位、乱序缓冲、迁移栅栏/播种与 ack-drop 夹具
  forwarder/  转发服务：落盘、组包、投递重试、规格切换重组、通道路由与迁移状态机（migration.ts）
  publisher/   发布端：组/批次状态机、暂停继续、回退点
  cli/         值班操作 CLI（含 migrate / routes）
scripts/
  dev-up.ts / dev-down.ts   本地一键启停
  verify.ts                 一键验证（6 阶段 41 项断言）
  verify-migration.ts       通道在线迁移一键验证（A/B 双接收实例 + 故障重启，35 项断言，80s 预算）
  harness.ts                验证用进程管理与等待工具（支持同服务多实例）
```

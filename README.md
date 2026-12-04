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
`FORWARDER_TICK_MS`、`PUBLISHER_TICK_MS`、`MAX_INFLIGHT`、`SHIPMENT_MAX_PACKETS`（一次合并投递最多携带的逻辑包数，默认 8）。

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
```

---

## 2. 一键验证（含故障夹具）

```bash
npm run verify
```

一条命令在**独立临时目录与端口**上拉起三端，约 13 秒（预算 80 秒，依赖安装时间另计）跑完
9 个阶段、55 项断言并输出可读结果，结束自动回收进程。数据与三端日志保留在输出的临时目录里。

| 阶段 | 夹具 / 场景 | 验证的保证 |
| --- | --- | --- |
| 1 基础语义 | 写 7 条（两整包+尾部），手动 flush | 先落盘、凑满一包才发、尾部手动发、不丢不重不乱序 |
| 2 暂停/继续 | 暂停后发布批次、暂停期间持续写记录 | 暂停只拦未启动批次；转发服务接收与投递不受影响；恢复后批次继续 |
| 3 ACK 迟到+宕机切换 | ACK 黑洞 + 接收端停机，停机中切规格 | 旧包确认不到也能切规格；旧在途包作废并按新规格重组；其他通道不断流；恢复后全部收敛 |
| 4 三端独立重启 | 依次重启 forwarder / publisher / receiver | 恢复后继续投递、继续发布；在途重试收敛；历史不丢 |
| 5 回退 | 对已多次切换的组执行回退 | 各通道回到各自最近一次发布前规格，回退后投递正常 |
| 6 有界性 | 600 条已收历史 + 1200/2400 条积压、带积压重启 | 续传位置检查走覆盖索引、常数级耗时，不随历史/积压线性增长 |
| 7 合并投递开销 | 64 通道各 1 个单条记录包同时就绪；空闲链路单包 | 健康链路 ≤8 次 HTTP 投递请求、接收库 ≤8 次事务；空闲小包最多等一个转发节拍 |
| 8 混送裁决 | 同批混入坏包 + 缺前序的包 | 其他可交付包仍整包入账；仅暂存的包不触发发送端清理；缺口补齐后按通道序号交付并确认 |
| 9 丢回执+重启 | 实收后丢失整批回执，分别重启转发端/接收端 | 各逻辑包只入账一次；内容、顺序、包边界一致；手动尾包保留自身边界 |

输出末尾是逐条 `✅/❌` 报告，例如：

```
✅ 旧在途包被作废为 superseded 并按新规格重组  (size=2, superseded=1, inflight=1)
✅ 64 个同时就绪的小包合并投递，HTTP 投递请求 ≤8 次  (receiver 计 8 次，forwarder 计 8 次)
✅ 接收库事务 ≤8 次（一次合并投递只提交一个事务）  (tx=8)
结果: 55/55 通过，耗时 12.8s（预算 80s）
```

> 故障夹具也可手工驱动：`POST /debug/blackhole {"on":true}` 让转发端投递全部强制失败
>（模拟 ACK 黑洞），`{"on":false}` 立即重置退避并续投。
> 接收端另有 `POST /debug/drop-response {"on":true}`（实收后丢失整批回执）与
> `POST /debug/reject {"packetKey":"...","times":N}`（把指定包当坏包拒收 N 次）两个夹具。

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

### 3.3 合并投递（shipment）：降低 HTTP 与接收库事务开销

- 发送阶段把各通道**到期的在途包**按每请求最多 `SHIPMENT_MAX_PACKETS`（默认 8）个**逻辑包**
  合并成一次 `POST /packets/batch`；64 个通道各 1 个小包同时就绪时，健康链路只需 8 次请求。
  运输层合并**不改任何包边界**：每个逻辑包仍带自己的 `packetKey` 与 seq 区间，手动尾包保留自身边界。
- 空闲链路不凑批：单个就绪小包在本节拍即随批发出，**最多等一个转发节拍**。
- 接收端对整批**只开一个 SQLite 事务**，逐包独立裁决、逐包回执：
  坏包只拒自身（回执带 `error`）、缺前序的包整包暂存（回执 `packetAccepted=false`）、
  其余可交付包**仍整包入账**并随该事务一起提交——64 个小包混送最多 8 次接收库事务。
- 发送端只凭 `packetAccepted=true` 的回执清理对应包；**暂存的包不触发任何清理**，
  保持在途稍后重试。缺口补齐后接收端 `drain` 按通道序号连收，重投拿到确认后才清理。
- 批内包按 `通道+首seq` 排序，同一通道的多个包在一次混送中也按序号交付。
- 实收后**丢失整批回执**（连接断开/超时）：发送端整批保持在途并幂等重投，
  接收端按 `packetKey` 去重，各逻辑包仍只入账一次；重启转发端或接收端均不改变该结论。
- 开销可观测：接收端 `/stats` 持久化计数 `deliveryRequests`（投递请求数）与
  `ingestTx`（接收库事务提交数），转发端 `/stats` 持久化计数 `deliveryRequests`。

### 3.4 规格切换、重组与迟到的 ACK

- 切换规格是转发端的一个事务：更新规格版本，并把该通道**所有在途旧包置 `superseded`**；
  已 `acked` 的包保持原样。
- 下一节拍起，作废包占用的记录按新规格**重新组包**（组包查询只排除仍 `inflight` 的占用）。
- ACK 协议按**单包**确认：接收端回报该 `packetKey` 是否被完整收下（`packetAccepted`），
  发送端只据此把这一个包置 `acked`，绝不因一个全局水位数字误判未确认的包。
- 发送端水位 = 从当前水位起、第一个仍在途包之前的连续确认位置，正确处理**乱序确认**。
- 于是“接收端在线但旧包 ACK 迟迟不到”时规格照样切换，其他通道照常投递。

### 3.5 暂停 / 继续 / 回退

- 暂停标记只存在于发布端。调度器对**暂停组**只拦住尚未启动的批次；已在切换中的单项继续完成。
  转发服务对暂停无感知，记录接收与投递完全不受影响。
- 发布是**批次**：同组批次排队，逐项驱动；单项失败自动回到 pending 重试，崩溃在 `switching`
  中途的单项重启后回到 pending 重新驱动。
- 每次成功发布都留一个**回退点**（记录该通道发布前的 `batchSize`）；回退即生成回退批次，
  把各通道切回各自最近一次发布前规格，成功后消费该回退点。

### 3.6 重启恢复

三端状态全部在 SQLite（WAL），进程无内存态：

- 转发端重启：未 ACK 的记录与在途/作废包都在盘上，后台循环从数据库恢复续传位置；
- 发布端重启：恢复 `switching` 半成品，批次继续驱动，并对转发端做初始规格对账；
- 接收端重启：水位、已收记录、缓冲包全部持久化，重复投递幂等。

### 3.7 有界性（不随历史/积压线性增长）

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
- `POST /channels/:channel/spec` `{batchSize}` 切换规格并作废旧在途包
- `POST /channels/:channel/flush` 手动发出尾部
- `GET /stats`（含 `deliveryRequests` 投递请求计数）、`GET /channels`、`GET /channels/:channel/pending`
- `GET /debug/plans`、`GET /debug/bench/:channel`、`POST /debug/blackhole`、`GET /debug/packets`

**receiver（默认 7101）**

- `POST /packets/batch` 合并投递（一次请求携带多个逻辑包，接收库一个事务，逐包回执 `{results[]}`）
- `POST /packets` 单包投递（兼容入口，幂等），返回 `{duplicate, newlyAccepted, watermark, packetAccepted}`
- `GET /stats`（含 `deliveryRequests` / `ingestTx` 开销计数）、`GET /dump`、`GET /packets`、`GET /health`
- `POST /debug/drop-response`、`POST /debug/reject`（故障夹具：丢整批回执 / 拒收坏包）

**publisher（默认 7103）**

- `POST /channels`、`GET /channels`、`GET /groups`
- `POST /groups/:group/publish|rollback|pause|resume`
- `GET /batches`、`GET /batches/:id/progress`、`GET /health`

---

## 5. 目录结构

```
src/
  common/      配置、HTTP 路由与客户端、共享类型
  receiver/    接收端：整包裁决、水位、乱序缓冲
  forwarder/   转发服务：落盘、组包、投递重试、规格切换重组
  publisher/   发布端：组/批次状态机、暂停继续、回退点
  cli/         值班操作 CLI
scripts/
  dev-up.ts / dev-down.ts   本地一键启停
  verify.ts                 一键验证（9 阶段 55 项断言）
  harness.ts                验证用进程管理与等待工具
```

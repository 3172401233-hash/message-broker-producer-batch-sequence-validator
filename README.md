# Message Broker Producer Batch Sequence Validator

用 Node.js 24.16.0 验证生产者 batch 的 `(producer, epoch, sequence)` 序号、broker 部分接受、整批重试重复写入、批内重复 sequence、epoch 切换和 dedup window。

> **模拟声明：本项目不连接任何真实 broker。** 所有 `brokerResponse`、accept/reject、offset、错误码、epoch/fence 以及 dedup window 种子状态都来自输入 JSON 或测试构造，仅用于离线验证恢复逻辑。

## 快速开始

运行环境已验证为 Node.js `v24.16.0`，项目使用 ESM 和 Node 内置测试运行器，无需安装依赖。

```bash
node --version
node --test

# 部分接受 + 整批重试：输出重复序号、缺失序号和恢复动作
node src/cli.js examples/partial-retry.json

# epoch 切换场景的可读文本报告
node src/cli.js examples/epoch-switch.json --format text

# 也可以从 stdin 读取场景
cat examples/partial-retry.json | node src/cli.js > report.json
```

`npm test` 等价于执行 `node --test`。CLI 校验成功时退出码为 `0`；JSON 或场景参数非法时返回非零退出码。报告中发现重复、缺失或 fence 属于正常校验结果，不代表 CLI 执行失败。

## 输入契约

`validateBatchScenario(input)` 和 CLI 接收同一个场景对象：

| 字段 | 说明 |
| --- | --- |
| `producer` | 非空生产者 ID，是序号幂等键的一部分。 |
| `epoch` | 初始 producer epoch，非负安全整数。 |
| `baseSequence` | 批次起始序号；未显式指定时，第 `i` 条记录的序号为 `baseSequence + i`。 |
| `records` | 批次记录数组。每条记录可含 `id`/`messageId`、`sequence`/`seq`/`sequenceNumber`、`value`/`payload`/`data`。 |
| `brokerResponse` | 首次发送的模拟 broker 响应，支持 `acceptedSequences`、`rejectedSequences`、`results`、`status`、`ok`、`error`、`brokerEpoch`、`fenced` 等字段。 |
| `retry` | 重试描述。可以是单个 attempt 对象、attempt 数组、`{ "attempts": [...] }`、`true`，或直接传一个 broker response（此时复用原 producer/epoch/base/records）。 |
| `dedupWindow` | 去重窗口。可传数字表示每 `(producer, epoch)` 的容量，或对象 `{ capacity, size, windowSize, span, ttlMs, now, entries }`。 |

重试 attempt 可覆盖 `epoch`、`baseSequence` 和 `records`；未覆盖时继承顶层值。典型结构见 `examples/partial-retry.json` 和 `examples/epoch-switch.json`。

### Broker 响应归一化

校验器会合并以下常见模拟格式：

- 已接受序号：`acceptedSequences`、`acceptedSequence`、`committedSequences`、`acknowledgedSequences`、`accepted`。
- 已拒绝序号：`rejectedSequences`、`rejectedSequence`、`failedSequences`、`deniedSequences`、`rejected`、`failed`。
- 逐条结果：`results`、`outcomes`、`acks`、`acknowledgements`、`responses`、`items`，每项可使用 `sequence`、`accepted`/`ok`/`committed`、`status`、`offset`、`error`。
- 错误与 epoch：`error.code`、`error.message`、`error.retryable`、`error.fatal`、`error.epoch`，以及顶层 `brokerEpoch`、`fenced`、`epochConflict`。

部分接受响应中，出现在 accepted 列表里的序号视为已接受；未出现在 accepted/rejected 列表中的批次记录视为 `not_acknowledged`。

## 核心语义

1. 规范幂等键为 `[producer, epoch, sequence]`。
2. 一个键第一次被 broker 接受时建立 canonical commit，并写入内存台账和 dedup window。
3. 同一 epoch 下重试已提交序号，且模拟 broker 又报告 accepted 时，该次出现标记为 `duplicate`，并写入 `duplicateMessages`；不会重复建立 canonical commit。
4. 批内两条记录使用相同 sequence 时，后一条标记为 `duplicate_sequence`/`invalid_sequence`，并产生 `RESEQUENCE_DUPLICATE_BATCH_RECORDS`。
5. epoch 是幂等键命名空间的一部分：`epoch 2:sequence 0` 与 `epoch 3:sequence 0` 不是同一个键。epoch 前进后，旧 epoch 未提交序号会保留在 `missingSequences` 中并标记 `supersededByEpochTransition: true`。
6. 回退 epoch、响应包含 `INVALID_PRODUCER_EPOCH`/`PRODUCER_FENCED` 等特征，或显式 `fenced: true` 时，该 attempt 的记录标记为 `epoch_fenced`，不会提交。
7. Dedup window 支持按 `(producer, epoch)` 限制条目数、sequence span 和 TTL；窗口外但仍在分析台账中的重复会额外提示扩展窗口或使用持久化序号台账。

## 输出说明

报告顶层包含：

- `summary`：记录数、attempt 数、已提交消息数、重复次数、原始重复写入数、缺失序号数、epoch 变化数、问题数和恢复动作数。
- `messages`：每条原始记录的最终状态、canonical commit、所有 attempt 结果和重复次数。
- `attempts`：每个请求的计数、broker 状态、错误、逐条结果和接受/拒绝序号。
- `duplicateMessages`（同时提供别名 `duplicates`）：重复消息/序号、类型、所在 attempt、是否为原始重复写入、是否仍在窗口内、首次提交信息。
- `missingSequences`：未形成 canonical commit 的序号、关联消息、最后一次 broker 结果、原因，以及是否已被更新 epoch 取代。
- `epochChanges`：epoch 从哪个值切换到哪个值、方向和所在 attempt。
- `issues`：批内重复序号、意外 broker 序号、旧 epoch 请求等校验问题。
- `recoveryActions`：按优先级排序的可执行恢复动作，包含 `code`、`severity`、`message`、`targets`、`steps`，连续缺失后缀还会给出 `suggestedBaseSequence`。
- `dedupWindow`：窗口配置、当前条目和驱逐记录。
- `simulated: true` 与 `simulationNotice`：再次标识所有 broker 状态为模拟。

消息最终状态包括：

| 状态 | 含义 |
| --- | --- |
| `committed` | 至少有一个非重复 canonical commit。 |
| `missing` | 最后已知结果为部分接受或未确认，序号仍未提交。 |
| `rejected` | broker 明确拒绝该序号。 |
| `epoch_fenced` | 请求使用被 fence 或回退的 epoch。 |
| `invalid_sequence` | 批内序号重复或序号布局不合法。 |
| `unknown` | 没有足够的 broker 响应判断提交状态。 |

常见恢复动作代码：

- `DEDUP_BY_PRODUCER_EPOCH_SEQUENCE`：按 producer/epoch/sequence 去重，保留首次提交和 offset，清理或对账重复写入。
- `RESEND_MISSING_SEQUENCES`：只重发缺失记录；连续后缀可从第一个缺失序号作为新的 `baseSequence`。
- `REINITIALIZE_PRODUCER_EPOCH`：停止旧 epoch 重试，刷新 producer epoch，并在新 epoch 下重建连续序号。
- `RECONCILE_SUPERSEDED_EPOCH_GAPS`：对账已被新 epoch 取代的旧会话缺口。
- `RESEQUENCE_DUPLICATE_BATCH_RECORDS`：重建批内唯一连续序号。
- `EXTEND_DEDUP_WINDOW_OR_PERSIST_LEDGER`：扩大窗口容量/TTL 或持久化提交台账。
- `STOP_ON_FATAL_BROKER_ERROR`：遇到 fatal/non-retryable 模拟错误时停止盲目重试。
- `BATCH_FULLY_COMMITTED`：没有重复或缺失时的成功结果。

## API 示例

```js
import { readFile } from 'node:fs/promises';
import { validateBatchScenario } from './src/index.js';

const scenario = JSON.parse(await readFile('examples/partial-retry.json', 'utf8'));
const report = validateBatchScenario(scenario);

console.log(report.summary);
console.log(report.duplicateMessages);
console.log(report.missingSequences);
console.log(report.recoveryActions);
```

## 测试覆盖

执行 `node --test` 会运行 14 个测试，覆盖：

- `test/batch-partial-retry.test.js`：batch 部分成功、整批重试导致前缀重复、缺失后缀 `102`、重试成功补齐后缀、无重试场景、批内重复 sequence。
- `test/epoch-switch.test.js`：epoch `2 -> 3` 切换、新 epoch 从 `0` 开始、跨 epoch 相同数字序号不算同一幂等键、回退 epoch 被 fence。
- `test/dedup-window.test.js`：窗口容量驱逐、TTL 过期、小窗口导致窗口外重复提示、种子窗口条目识别。
- `test/cli.test.js`：JSON 文件输出、文本报告、stdin 输入和示例端到端运行。

## 目录结构

```text
src/sequence.js          序号、epoch、identity key 和记录序号分配
src/dedup-window.js      容量/span/TTL 去重窗口
src/broker-response.js   模拟 broker 响应格式归一化
src/validator.js         批次状态机、提交状态、重复/缺失/恢复动作
src/format.js            CLI 文本报告
src/cli.js               命令行入口
src/index.js             公共 API 导出
examples/                可运行的模拟场景
test/                    node:test 测试
```

## 模拟边界

该仓库是离线序号与恢复策略验证器，不是 broker 客户端，也不会发起网络请求。真实系统中的 producer epoch、sequence 回绕、分区、事务、offset 提交和 broker 去重语义可能因 Kafka、Pulsar、Redpanda 或其他消息中间件及版本而异；本仓库中的所有 broker 行为均为任务输入驱动的模拟。

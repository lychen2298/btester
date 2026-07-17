# 撮合与行情容量压测工具 MVP

本项目是一个可搬运的撮合与行情压测工具。它同时提供动态 Protobuf 正确性链路和静态 Protobuf 性能链路；性能链路支持报价发送/ACK 校验、行情接收/序号校验、多连接、多实例聚合和分层容量验收。

源码位于 Mac 本地目录，但编译、测试和运行必须在 Docker 容器 `linux-demo-dev-container` 中完成。容器内项目路径是 `/workspace/btester`。

## 模块功能

- `scenarios/local.yaml`: 本地端到端场景。定义测试规模、网络地址、数据源、报价模板、订阅模板和字段 mutation 规则。
- `templates/*.json`: Protobuf 消息基础模板。模板提供固定结构和默认值，运行时由 mutation 覆盖动态字段。
- `data/*.csv`: 压测数据源。当前包含参与方、交易员、账户、合约、市场、基准价、tick 和权重等数据。
- `proto/source/trading.proto`: 样例业务协议文件。`proto/generate.sh` 根据该文件生成静态 Go 类型和 descriptor。
- `proto/generated/go`: `protoc-gen-go` 生成的静态 Protobuf 类型，性能链路直接依赖这些类型。
- `internal/config`: 读取 YAML 场景配置，并补齐默认值。
- `internal/protocol`: 动态 Protobuf registry、消息类型编号、HTTP body 内的 FrameCodec 和字段访问工具。
- `internal/template`: 加载 protojson/binary/textproto 模板，把 YAML mutation 编译成字段写入函数，并生成最终 Protobuf bytes。
- `internal/datasource`: 加载 CSV 数据源，提供轮询、随机、权重、热点、序列号、时间戳和随机整数等生成能力。
- `internal/agent`: 正确性客户端层。通过 HTTP 批量发送报价或建立行情响应流，并统计 ack、成交、行情重复和序号缺口。
- `internal/perf`: 高性能数据面。启动时加载并类型化 CSV，运行时使用静态字段号、批量 HTTP POST、流式读取、多连接 worker 和低开销统计。
- `internal/matcher`: 简单订单簿，按价格优先、同价 FIFO 撮合买卖单。
- `internal/sim`: 交易所模拟器。提供订单 HTTP、行情流 HTTP 和 Admin HTTP，处理报价、撤单、撮合、成交回报和行情发布。
- `cmd/order-agent`、`cmd/marketdata-agent`: 可独立部署的正确性/性能 agent。
- `cmd/exchange-simulator`: 功能模拟器命令入口。
- `cmd/perf-endpoint`: 分层容量验收使用的静态 quote sink 和行情 source。
- `cmd/perf-aggregate`: 汇总多个 agent 实例的 JSON 性能报告。
- `scripts/e2e.sh`: 动态模板正确性端到端脚本。
- `scripts/perf.sh`: 连接真实对端时启动多个报价或行情实例并汇总。
- `scripts/perf_acceptance.sh`: 同时运行静态 probe、报价 agent 和行情 agent，验证压测工具本身的容量。

## 调用链路

端到端主链路如下：

```text
scenarios/local.yaml
        |
        v
config.LoadScenario
        |
        v
datasource.LoadManager 读取 CSV 数据源
        |
        v
template.CompilePlan 加载模板并编译 mutation
        |
        v
agent.RunMarketDataAgent 生成 SubscribeRequest
agent.RunOrderAgent      生成 QuoteRequest
        |
        v
protocol.FrameCodec 编码 HTTP body 内的业务 frame
        |
        v
sim.Exchange 接收订单/订阅请求
        |
        v
matcher.Book 撮合订单
        |
        v
sim.Exchange 返回 OrderAck/TradeResponse，发布 MarketDataUpdate
        |
        v
agent 统计 summary-order.json 和 summary-md.json
```

高性能链路：

```text
scenarios/local.yaml + proto/generated/go + data/*.csv
        |
        v
perf.loadStaticData 启动时把 CSV 字符串转换为类型化数据
        |
        +--> order-agent: 每 worker 静态 wire 编码 -> 批量 Write -> 并行 ACK 投影解析
        |
        +--> marketdata-agent: 静态订阅 -> 大块读取 -> channel_id/sequence 投影解析
        |
        v
每 worker 无共享热路径，按秒统计，结束后生成 JSON 并多实例聚合
```

报价链路：

1. `RunOrderAgent` 加载 `templates.quote`。
2. `template.CompilePlan` 读取 `templates/quote_template.json`。
3. 每条消息先通过 `NewContext` 从 `participants` 和 `instruments` 数据源取行。
4. `Generate` 执行 mutation，写入机构、交易员、账户、合约、价格、数量、方向、订单号和发送时间。
5. `FrameCodec` 把 QuoteRequest 包成 `message_type=1` 的 frame，多条 frame 放入一个 HTTP POST body。
6. `internal/sim` 处理批量 POST，返回包含 ACK/成交 frame 的 HTTP response，必要时进入 `internal/matcher` 撮合。
7. 撮合后返回 TradeResponse，并发布 Top of Book 或成交行情。

订阅链路：

1. `RunMarketDataAgent` 加载 `templates.subscribe`。
2. `template.CompilePlan` 读取 `templates/subscribe_template.json`。
3. `Generate` 生成 SubscribeRequest，写入订阅方身份、请求号和合约列表。
4. agent 使用 SubscribeRequest Protobuf 作为 HTTP POST body 建立行情长响应。
5. `internal/sim` 保存订阅过滤条件并立即 flush HTTP response header。
6. 后续订单簿变化时，模拟器向匹配订阅推送 MarketDataUpdate。
7. 行情 agent 按 `channel_id + sequence` 检查重复行情和序号缺口。

## 使用方法

所有命令都在容器中执行，不使用 Mac 本地 Go 或 Python 环境。

验证单元测试：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go test ./...'
```

验证编译：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go build ./...'
```

运行端到端：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/e2e.sh'
```

覆盖场景文件或模拟器模式：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && SCENARIO=scenarios/local.yaml MODE=stateful-match bash scripts/e2e.sh'
```

如果容器访问默认 `proxy.golang.org` 超时，可临时指定 Go 代理生成或刷新依赖校验文件：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && GOPROXY=https://goproxy.cn,direct go mod tidy'
```

当前已验证：

- `go test ./...` 通过。
- `go build ./...` 通过。
- `bash scripts/e2e.sh` 通过。

## 50 万 TPS 性能模式

`performance.target_tps` 表示所有同类 agent 实例的聚合目标。报价和行情分别按 50 万 TPS 验收：报价要求发送 TPS 和 ACK 校验 TPS 都达到目标；行情要求接收和序号校验 TPS 都达到目标。两个 agent 可以部署为不同进程或不同容器，同时运行。

性能模式的关键配置：

- `warmup`、`duration`: 预热和正式采集窗口。
- `target_tps`: 所有实例聚合目标，默认 `500000`。
- `rate_headroom`: 报价调度余量，默认场景为 1%，不改变报告中的验收目标。
- `workers`: 每实例的独立 HTTP client/流数量。每个 worker 独占数据、随机源、buffer 和连接池。
- `batch_messages`: 一个报价 HTTP POST body 聚合的 frame 数。
- `instance_id`、`instance_count`: 实例分片。`scripts/perf.sh` 会通过环境变量覆盖。
- `subscribe_all`: 行情是否全量订阅。真实分片行情建议设为 `false` 并让不同实例订阅不同分片。

HTTP 接口约定：

- 报价使用 `POST /v1/quotes:batch`，`Content-Type: application/x-btester-frames`。请求 body 是连续的 QuoteRequest frame，响应 body 是对应的 OrderAck/TradeResponse frame。连接使用 HTTP Keep-Alive。
- 行情使用 `POST /v1/marketdata:subscribe`，`Content-Type: application/x-protobuf`。请求 body 是单条 SubscribeRequest Protobuf，响应为 `application/x-btester-frames` 长流，服务端每批行情写入后立即 flush。
- 配置可以填写完整 URL；只填写 `host:port` 时会自动补 `http://` 和默认路径。项目内模拟器和 probe 只监听明文 HTTP，真实 HTTPS 地址可由 agent 直接访问。

### 快速容量验收

以下命令会启动专用静态 quote sink 和行情 source，同时运行报价与行情 agent。probe 只用于验证压测工具容量，不代表真实交易系统性能。

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && WARMUP=20s DURATION=120s TARGET_TPS=500000 WORKERS=4 INSTANCES=1 bash scripts/perf_acceptance.sh'
```

结果写入 `_tmp/perf-acceptance/<run-id>/`：

- `quote-aggregate.json`: 多实例报价聚合结果。
- `marketdata-aggregate.json`: 多实例行情聚合结果。
- `quote-*.json`、`marketdata-*.json`: 每个实例的原始报告。
- `*.log`: 每秒瞬时 TPS 和 probe 日志。

聚合报告中 `passed=true` 才表示达到目标。报价通过条件是 `send_tps >= 500000`、`validated_tps >= 500000`、`errors=0`；行情通过条件是 `validated_tps >= 500000`、`errors=0`、`duplicates=0`、`sequence_gaps=0`。

### 连接真实对端

先把 `network.order_entry` 和 `network.market_data` 改为真实服务地址，然后分别运行。下面示例各启动两个 agent 实例，配置中的 50 万目标会平均分摊到实例：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/perf.sh quote scenarios/local.yaml 2'
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/perf.sh marketdata scenarios/local.yaml 2'
```

同时运行：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/perf.sh all scenarios/local.yaml 2'
```

生产压测建议让报价实例、行情实例和被测服务分别使用独立容器或主机。不要使用当前功能模拟器作为 50 万 TPS 服务端，它包含动态 Protobuf、撮合和逐条发布逻辑，会先成为瓶颈。

### 逐层验收步骤

1. 静态代码生成与协议一致性

   ```bash
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash proto/generate.sh && go test ./internal/perf ./internal/protocol'
   ```

   通过标准：静态生成成功；wire 兼容测试通过；直接编码的报价可以由生成的 `QuoteRequest` 反序列化。

2. CPU 编解码微基准

   ```bash
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go test ./internal/perf -run "^$" -bench . -benchmem -benchtime=5s'
   ```

   通过标准：报价静态编码至少 100 万条/秒并保持 `0 allocs/op`；行情投影解析至少 100 万条/秒并保持 `0 allocs/op`。建议保留两倍以上余量。

3. 报价 HTTP 单链路

   使用 `perf-endpoint -mode quote-sink` 和一个 `order-agent` 实例，先测试 10 万，再按 `20万、30万、40万、50万` 递增。每级预热 10 秒、采集 60 秒。通过标准：发送和 ACK 校验都达到该级目标，错误为 0，p99 不持续恶化。

4. 行情 HTTP 流单链路

   使用 `perf-endpoint -mode marketdata-source` 和一个 `marketdata-agent` 实例，按相同步骤递增。source TPS 应比验收目标高 1%～2%。通过标准：接收和校验达到目标，错误、重复和缺口均为 0。

5. 同时运行验收

   执行 `scripts/perf_acceptance.sh`，同时产生 50 万报价/ACK 和 50 万行情。正式采集至少 120 秒。通过标准：两个 aggregate 报告同时为 `passed=true`。

6. 多实例聚合

   分别测试 `1、2、4` 个实例。每个实例设置唯一 `instance_id`，聚合 TPS 达到 50 万，不能通过重复订阅同一行情流虚增业务事件数。真实系统有频道或合约分片时，应按分片分配实例。

7. 资源和网络验收

   在目标 Linux 环境记录每个实例的 CPU、RSS、GC、上下文切换和网络吞吐。压测端 CPU 持续低于 80%、无频繁 GC、无 socket 错误，网络带宽至少保留 30% 余量。Docker Desktop 回环结果不能替代目标内网机器结果。

8. 稳定性和真实服务验收

   先进行 30 分钟 probe 耐久测试，再连接真实服务运行 2～5 分钟阶梯压测和至少 30 分钟目标负载。确认对端收到的报价数、返回 ACK 数和发布行情数与 agent 报告一致。

当前 HTTP 版本容器短时基线（Linux/arm64，4 个可见 CPU）：报价和行情同时运行 2 秒时，报价发送和 ACK 校验均约 50.48 万 TPS，行情接收校验约 51.01 万 TPS，错误、重复和序号缺口均为 0。该数据只说明本机静态 probe 短时达标，不是生产环境容量承诺。

## 场景配置说明

`scenarios/local.yaml` 是运行入口配置，主要分为六段：

- `test`: 控制随机种子、运行模式、消息数量、agent ID 和 worker 数。
- `network`: 控制订单批量 HTTP URL、行情订阅流 HTTP URL 和 Admin HTTP 地址。
- `agents`: 控制 agent 运行模式。`correctness` 每次 clone 模板，`performance` 复用模板对象。
- `performance`: 控制静态性能引擎的目标、时长、worker、批量、buffer 和实例分片。
- `data_sources`: 定义 CSV 数据源和选行策略。
- `templates`: 定义每类业务消息的 Protobuf 类型、模板文件和字段 mutation。

常见 mutation 类型：

- `row_column`: 从某个 CSV 行上下文取列值。
- `sequence`: 生成递增序列号。
- `timestamp`: 生成当前时间戳。
- `random_int`: 生成指定范围和步长的随机整数。
- `weighted_enum`: 按权重选择枚举值。
- `price_around_base`: 基于 CSV 中的 `base_price` 和 `tick_size` 生成价格。
- `instrument_list`: 为 repeated string 字段生成合约列表。
- `active_order`: 从 worker 已记录的活跃订单中选择订单号，适合撤单流。
- `constant`: 写入固定值。

## 内网迁移与部署要求

最低要求：

- Linux 容器或 Linux 主机。
- Go 1.22+。
- 项目源码，包括 `go.mod`、`go.sum`、`internal/`、`scenarios/`、`templates/`、`data/`、`proto/`、`scripts/`。
- 如果内网不能访问公网 Go module proxy，需要提前准备 `vendor/` 或内网 Go proxy。

推荐离线迁移流程：

1. 在外网或可访问依赖代理的环境中整理依赖：

   ```bash
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go mod tidy'
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go mod vendor'
   ```

2. 将源码和 `vendor/` 一起搬入内网。

3. 在内网使用 vendor 构建和测试：

   ```bash
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go test -mod=vendor ./...'
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go build -mod=vendor ./...'
   docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/e2e.sh'
   ```

4. 运行已构建二进制不需要安装 `protoc`。只有修改 `.proto` 并重新生成静态 Go 文件时，内网构建机才需要 `protoc` 和 `protoc-gen-go v1.34.2`。

当前限制：

- 动态正确性链路仍使用 `internal/protocol/schema.go` 内置 descriptor；修改 proto 后要同步更新，或后续改为加载 `proto/descriptor/trading.desc`。
- 性能链路中的报价 wire encoder、ACK 投影和行情投影依赖固定字段号。启动时会与生成类型校验关键字段，但业务字段整体变化时仍需同步修改 `internal/perf/wire.go`。
- 当前功能模拟器用于业务正确性，不作为 50 万 TPS 服务端基准。

## 更换报价和订阅 Proto 的方法

更换业务 proto 时，不能只替换 `proto/source/trading.proto`。静态性能链路依赖生成的 Go 类型和固定字段号，动态正确性链路依赖内置 descriptor，HTTP body 中的 frame 还依赖消息类型编号。

### 1. 更新协议定义

先更新或替换：

```text
proto/source/trading.proto
```

确保新的报价和订阅消息包含压测链路需要的字段，或者同步修改代码适配新字段。

当前代码默认使用：

- 报价请求：`trading.v1.QuoteRequest`
- 订阅请求：`trading.v1.SubscribeRequest`
- 订单确认：`trading.v1.OrderAck`
- 成交回报：`trading.v1.TradeResponse`
- 行情更新：`trading.v1.MarketDataUpdate`

### 2. 生成静态 Go 类型和 descriptor

在装有 `protoc` 和 `protoc-gen-go v1.34.2` 的容器中执行：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash proto/generate.sh'
```

生成结果：

```text
proto/generated/go/<go_package>/*.pb.go
proto/descriptor/trading.desc
```

生成文件需要和源码一起提交、构建和迁移。运行性能 agent 时不需要安装 `protoc`。

动态正确性链路还需要修改：

修改：

```text
internal/protocol/schema.go
```

需要让 `tradingFileDescriptor()` 中的 enum、message、field number、field type 与新 proto 保持一致。否则 `template.CompilePlan` 会找不到字段，或 `reg.Unmarshal` 会按旧结构解析。

需要让 `tradingFileDescriptor()` 与新 proto 保持一致。更长期的做法是让 `NewRegistry()` 加载生成的 `proto/descriptor/trading.desc`。

### 3. 更新消息类型编号

修改：

```text
internal/protocol/types.go
```

至少检查：

- `TypeQuoteRequest`
- `TypeSubscribeRequest`
- `TypeOrderAck`
- `TypeTradeResponse`
- `TypeMarketDataUpdate`
- `MessageTypeByName`
- `NameByMessageType`

如果新系统对 HTTP body 内 frame 的 message type 编号不同，这里必须同步调整。

### 4. 更新模板文件

修改或新增：

```text
templates/quote_template.json
templates/subscribe_template.json
```

模板字段名必须使用新 Protobuf 的 JSON 字段名。字段类型也要匹配，例如 int64 在 protojson 中通常可以写成字符串。

如果模板文件名或格式变化，更新：

```text
scenarios/local.yaml
templates:
  quote:
    message_type: 新报价消息全名
    format: protojson
    file: templates/新的报价模板.json
  subscribe:
    message_type: 新订阅消息全名
    format: protojson
    file: templates/新的订阅模板.json
```

### 5. 更新 mutation 字段路径

修改：

```text
scenarios/local.yaml
templates.quote.mutations
templates.subscribe.mutations
```

每个 `field` 必须是新消息里的字段路径。例如旧字段：

```yaml
- field: header.institution_code
  source: {type: row_column, context: participant, column: institution_code}
```

如果新 proto 改成：

```proto
message QuoteRequest {
  string firm_id = 1;
}
```

则 YAML 也要改成：

```yaml
- field: firm_id
  source: {type: row_column, context: participant, column: institution_code}
```

如果新增字段的数据来自 CSV，需要同步更新 `data/*.csv` 和 `data_sources`。

### 6. 更新模拟器字段访问逻辑

修改：

```text
internal/sim/sim.go
internal/protocol/access.go
```

当前模拟器按固定字段名读取报价：

- `header.institution_code`
- `header.trader_code`
- `client_order_id`
- `instrument_code`
- `side`
- `price`
- `quantity`

如果新 QuoteRequest 字段名变化，需要同步修改 `quoteToOrder()`。

当前订阅逻辑读取：

- `instrument_codes`
- `subscribe_all`

如果新 SubscribeRequest 字段名变化，需要同步修改 `handleMDConn()`。

当前行情 agent 读取 MarketDataUpdate：

- `channel_id`
- `sequence`

如果新行情消息字段名变化，需要同步修改 `RunMarketDataAgent()` 的序号检查。

静态性能链路还要修改：

```text
internal/perf/wire.go
internal/perf/probe.go
```

`wire.go` 中的报价 encoder、ACK decoder 和行情 decoder 使用编译期字段号。修改字段号或字段类型后必须同步更新，并扩展 `validateStaticSchema()`。`probe.go` 是分层验收对端，也必须使用相同协议。`internal/perf/wire_test.go` 会验证静态 wire 与生成类型兼容。

### 7. 验证

完成替换后，在容器内执行：

```bash
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash proto/generate.sh'
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go test ./...'
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && go build ./...'
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && bash scripts/e2e.sh'
docker exec linux-demo-dev-container sh -lc 'cd /workspace/btester && WARMUP=5s DURATION=10s bash scripts/perf_acceptance.sh'
```

如果 `CompilePlan` 报字段不存在，优先检查：

- `internal/protocol/schema.go` 是否包含新字段。
- `scenarios/local.yaml` 的 `field` 路径是否与新 proto 一致。
- 模板 JSON 是否使用了新 proto 支持的字段。

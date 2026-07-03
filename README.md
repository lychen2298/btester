# 撮合与行情容量压测工具 MVP

这个仓库实现了一个可搬运的 MVP：动态 Protobuf 模板加载、字段 MutationPlan、确定性数据源、Go 版撮合与行情模拟器、订单/行情 agent、`template-tool`、样例数据和测试。

当前环境没有 `go`、`gofmt`、`protoc`，所以源码已就位但未在本机完成 Go 编译验证。安装 Go 1.22+ 后建议先运行 `gofmt -w .`，再执行下面的验证命令。

## 目录

- `proto/source/trading.proto`: 外网验证用样例协议。
- `internal/protocol`: 动态 Protobuf descriptor、FrameCodec、字段访问工具。
- `internal/template`: binary/protojson/textproto 模板加载和 MutationPlan。
- `internal/datasource`: CSV 行源、轮询、随机、权重、热点、序列、时间戳、随机整数。
- `internal/matcher`: 价格优先、同价 FIFO 的简单订单簿。
- `internal/sim`: `exchange-simulator` TCP/HTTP 服务。
- `cmd/order-agent`: 报价 agent。
- `cmd/marketdata-agent`: 行情订阅 agent。
- `cmd/template-tool`: 模板检查、转换、场景校验工具。
- `scenarios/local.yaml`: 完整本地场景。

## 生成 Protobuf

如果内网/外网安装了 `protoc` 和 `protoc-gen-go`：

```bash
bash proto/generate.sh
```

MVP 运行时使用内置动态 descriptor，因此样例可以先不依赖生成代码。替换为真实 `.proto` 时，建议把 adapter 和 descriptor 构建切换到生产生成代码。

## 验证

```bash
go test ./...
go test -race ./...
go test -bench=. ./...
go build ./...
```

## 本地端到端

```bash
bash scripts/e2e.sh
```

等价手工步骤：

```bash
go run ./cmd/exchange-simulator -mode stateful-match
go run ./cmd/marketdata-agent -scenario scenarios/local.yaml -summary summary-md.json
go run ./cmd/order-agent -scenario scenarios/local.yaml -summary summary-order.json
curl http://127.0.0.1:19090/state
```

## template-tool

```bash
go run ./cmd/template-tool inspect \
  --type trading.v1.QuoteRequest \
  --format protojson \
  --file templates/quote_template.json

go run ./cmd/template-tool convert \
  --type trading.v1.QuoteRequest \
  --from protojson \
  --to binary \
  --input templates/quote_template.json \
  --output templates/quote_template.pb

go run ./cmd/template-tool validate --scenario scenarios/local.yaml
```

## 已实现能力

- 模板格式：`binary`、`protojson`、`textproto`。
- MutationPlan：启动期解析字段路径，运行期复用 descriptor 链。
- 数据源：`csv_rows`、`round_robin`、`uniform_random`、`weighted`、`hotspot`、`sequence`、`timestamp`、`random_int`、`weighted_enum`、`active_order`、`price_around_base`、订阅用 `instrument_list`。
- 模拟器：订单 TCP、行情 TCP、Admin HTTP、报价、撤单、成交、Top of Book、成交行情、订阅过滤、行情序号。
- 运行模式：`ack-only`、`stateful-match`、`fault-injection`。
- 故障注入：固定延迟、拒单、丢回报、重复回报、行情缺口、行情重复、按消息数断线。

## 内网离线搬运

源码搬运前可以直接执行：

```bash
bash scripts/package_release.sh
```

或手工执行：

```bash
go mod tidy
go mod vendor
go build ./...
mkdir -p release/bin
cp exchange-simulator order-agent marketdata-agent template-tool release/bin/
cp -R controller scenarios templates data proto scripts README.md release/
find release -type f -print0 | xargs -0 shasum -a 256 > release/SHA256SUMS
```

内网只运行二进制时不需要安装 `protoc`。如需内网重新构建，携带 `vendor/` 并使用：

```bash
go build -mod=vendor ./...
```

# Go Actor Framework

一个完整的 Go 语言 Actor 框架，支持监督者、Actor 池、自动扩缩容、优雅关闭、强制停止和 Prometheus 指标监控。

详细的内容介绍全在微信公众号中。干货持续更新，敬请关注「代码扳手」微信公众号：
<img width="430" height="430" alt="image" src="https://github.com/user-attachments/assets/bf5948e8-5d4f-431e-b1b3-e80a135630a8" />

## 特性
- **Actor模型**：每个 Actor 独立处理消息，支持父子关系和重启策略。
- **监督者模式**：支持异常捕获与自动重启，灵活配置重启策略和次数。
- **Actor池与自动扩缩容**：可动态调整 worker 数量，支持高低阈值自动扩缩容。
- **优雅关闭与强制停止**：支持优雅关闭所有 Actor，超时后强制停止。
- **Prometheus监控**：内置队列长度、池大小、重启次数等指标，便于运维监控。

## 依赖
- Go 1.25.2+
- Prometheus Client Golang

## 安装依赖
```sh
go mod tidy
```

## 运行示例
```sh
go run go-actor-framework.go
```

## 主要结构
- `Props`：Actor属性配置，包括处理函数、邮箱容量、重启策略等。
- `ActorRef`：Actor引用，支持消息发送和关闭检测。
- `Context`：Actor上下文，包含自身引用、状态、系统指针等。
- `actorSystem`：Actor系统，管理所有Actor及其生命周期。
- `ActorPool`：Actor池，支持自动扩缩容和轮询分发消息。
- `AutoScalerConfig`：自动扩缩容参数配置。

## Prometheus 指标
- `actor_queue_length`：每个Actor当前待处理消息数。
- `actor_pool_size`：当前Actor池大小。
- `actor_restarts_total`：Actor重启次数。

## 示例说明
主函数演示了如何：
- 启动Prometheus指标服务（默认端口2112）。
- 创建Actor系统和池，配置自动扩缩容。
- 持续发送消息，模拟故障和负载。
- 定时更新Prometheus指标。
- 支持优雅关闭和超时强制停止。

## 监控
启动后可通过 Prometheus 采集 `localhost:2112/metrics`。

## 许可证
MIT

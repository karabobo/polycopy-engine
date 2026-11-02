## Target
Leader 独立的 `gtd_expiry_mode=market_close`，只用于新挂单。
## Dependents
配置校验/存储/面板导出、意图快照、FAK 后备及直接 GTD、恢复的原到期时间。
## Affected Stories
CONFIG-04；原金额分档与 PERF-07 观测文档修改保留。
## Test Coverage
配置往返、默认 200 秒、市场身份/结束时间校验、临近结束拒绝、快照冻结；完整 Rust 门禁。
## Risk: Medium
到期时间决定挂单与资金预留期限；沿用 GTD 生命周期，不引入 GTC 或重签旧订单。
## Recommended action
先补回归测试，Gamma 精确市场 endDate 与周期 slug 交叉校验。仅 leader1 应用，服务既有结算熔断保持。

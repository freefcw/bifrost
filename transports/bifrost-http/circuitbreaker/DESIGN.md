# 上游熔断（circuit breaker）

面向 OSS Bifrost 的可选插件：跟踪上游是否还能用，并在失败达到阈值后跳过它，让请求走已经配置好的 fallback。插件默认不加载。不启用时，请求路径与原来一致（key 选择里多一次找不到值的 context 读取）。

企业版 `circuit_breaker_config` 不适合这件事。那套策略看的是响应头，并且自己指定 fallback 的 provider/model。这里要的是：连接被掐断、超时、500/502/503/504/529 时，别再把每次请求都打到已经挂掉的上游；429 可以按 key 隔离；调用方自己配的 fallback 链保持不变。所以配置写在 `plugins`，不读、不写 `circuit_breaker_config`。

## 状态机

每个熔断器有三种状态：

- **closed**：正常放行。连续失败次数达到 `failure_threshold` 后变为 open。
- **open**：在 `cooldown_seconds` 之内拒绝新的尝试，直接把**上一次真实上游错误**交回去（状态码、type、message），并允许 fallback。不会返回自己编的 `circuit_open`，除非还没有任何一次失败落袋（请求还挂在路上，见下面的并发）。
- **half-open**：冷却结束。provider 级和 model 级只放行 **1** 次探测（`max_probes` 只作用于 model 的 half-open 和“已经不健康”时的在途上限）。探测成功则关闭；探测再失败则立刻重新 open 一整段冷却。探测如果一直不返回，过一个 cooldown 后允许下一次探测。

成功会把对应熔断器的失败计数清零。一次失败把模型标成 degraded 之后，在那之前已经发出、后来成功的请求仍会把这个 degraded 清掉；只有已经 hard-open 的熔断器不会被更早的成功关掉。同一次请求的 attempt trail 里记下来的失败，不会在这次请求最终成功时把模型留在 degraded。更早发出的失败结果也不会再叠加到已经记下的失败上，也不会清掉更新的 open。取消请求不计数。插件自己回放的错误也不再计数，避免冷却被不断往后推。

## 粒度

| 失败 | 熔断范围 | 原因 |
| --- | --- | --- |
| 连接失败（`provider_connection_failed`，对端在第一个响应字节之前把连接关掉） | 整个 provider | 同一条上游链路，换 key 或换 model 也到不了 |
| 超时、HTTP 500 / 502 / 503 / 504 / 529 | 仅这个 provider 上的这个 model | 同一 provider 的其他 model 不受影响。这些状态码的正文里即使写了 rate limit，也算这个 model，不算 key。其他 5xx 不在 `ClassifyFailure` 的瞬时集合里，不计数 |
| HTTP 429（仅当 `count_rate_limit: true`） | provider + model + key | 只认状态码 429。其他 key 继续用 |
| 4xx（参数、鉴权、配额、模型不存在等）、取消、无法归类的错误 | 不计数 | 不是上游宕机 |

Key 选择发生在 `PreLLMHook` 之后。插件在 pre-hook 里把已经 open 的 key id 写进 `bifrost-circuit-skip-key-ids`，core 的 key 选择会跳过它们。调用方显式 pin 的 key 不会被静默换成另一把：那把 key 自己 open 时，这次尝试直接回放它的 429（或上次的错误），再走 fallback 链。若配置里每一把还能服务该 model 的 key 都 open，则整次尝试回放其中一把的真实错误，而不是再去打上游。

## 并发

健康时不限制并发（`max_inflight` 默认为 0）。

下面两种情况把**失败之后新进入的**尝试限制到 `max_probes`（默认 1）次在途。失败之前已经在途的请求不占这个名额：

- 已经有过一次计数失败，但还没到打开阈值；
- 有**流式**调用超过 `slow_threshold_seconds`（默认 10 秒）仍没有第一个字节。第一个 chunk 到达后不再算挂起。非流式请求只看总耗时，无论多久都不算慢，也不会因为这个把模型标成 degraded 或触发 probe 上限。

`max_inflight` 是硬上限，只作用在 primary（fallback index ≤ 0），健康时也生效。它不作用在 fallback 上：primary 被这道上限挡住时，请求仍走 fallback，调用方拿到的是 fallback 的结果，而不是 primary 的合成 503。一次故障刚开始、所有请求同时发出、失败还没返回时，只有这个上限能挡住 primary。不设置的话，这一波仍会打到上游——在失败返回之前，熔断器无从知道上游已经死了。

## 配置

```json
{
  "plugins": [
    {
      "name": "circuitbreaker",
      "enabled": true,
      "config": {
        "failure_threshold": 2,
        "cooldown_seconds": 15,
        "slow_threshold_seconds": 10,
        "max_inflight": 0,
        "max_probes": 1,
        "count_rate_limit": false
      }
    }
  ]
}
```

省略的字段用默认值。`slow_threshold_seconds: 0` 关闭流式首字节判断。`max_inflight: 0` 表示 primary 不封顶。`count_rate_limit` 默认 false。重新加载插件会新建状态，已打开的熔断器会清空。

`transports/go.mod` 固定的是已发布的 `core v1.15.2`，里面没有 `BifrostContextKeyCircuitSkipKeyIDs`。本地编译必须先 `make setup-workspace`（生成 gitignore 的 `go.work`），再 `make build LOCAL=1`。不带 `LOCAL=1` 的 `make build` 会关掉 workspace，链到发布版 core，编不过。

插件排在 governance、routing 和 semantic cache 之后的 builtin 组里。缓存命中不会被当成上游成功；未通过鉴权的请求会先被拒绝。被跳过的尝试不会打到上游。fallback 那一次会完整走过后面的插件。

## 限制

- 不提供 Prometheus 指标，只在打开、关闭和探测时打 info 日志。
- 不改 UI。企业版的 Circuit Breaker 页面是另一套基于响应头的策略。
- 半开探测：provider 级始终只有 1 个；key 级在冷却结束后重新进入选择池，不单飞。429 很快，即使冷却后有一小撮打到同一把 key，也会马上再次打开。
- 超时按 model 计，不按整个 provider 计。一个 model 挂了不会挡住同 provider 的其他 model；若整台机器都不响应，每个 model 要各自越过失败阈值。流式调用还可以被首字节阈值挡住；非流式调用不会因为总耗时被当成挂起。
- 调用方取消不计数。上游超时（`RequestTimedOut`）按 model 计。
- 连接失败按整个 provider 计。
- 跳过时回放的是打开熔断器的那次错误，冷却期间不会更新，直到探测。
- 在第一次失败还没返回、又没有 `max_inflight` 时，同时发出的那一波请求仍会到达上游。

## 请求路径上的成本

插件未启用：不在插件链上。key 选择多一次 context 查找，找不到就返回，没有分配。

插件启用且上游健康：pre-hook 拿一把互斥锁，查 map，记一条在途再放行。请求正常结束后，如果这个 model 没有失败也没有别的在途请求，条目会删掉，所以不同的 model 名不会留在 map 里。没有 key 处于 open 时，不会去拉 key 列表。流式响应已经出过字节后再断连，只记在这个 model 上，不打开整个 provider。

---

# Upstream circuit breaker

Opt-in plugin for OSS Bifrost. It tracks whether an upstream is usable and, after enough failures, skips it so the request's own fallback chain runs. The plugin is not loaded unless configured. With it absent, the request path is unchanged aside from one context lookup in key selection that finds nothing.

The enterprise `circuit_breaker_config` does not fit. Those policies watch response headers and name their own fallback provider and model. This plugin is for connection drops, timeouts and HTTP 500/502/503/504/529, with optional per-key 429s, on the fallback chain the caller already configured. It is configured under `plugins` and does not read or write `circuit_breaker_config`.

## State machine

- **closed**. Requests pass. `failure_threshold` consecutive counted failures open it.
- **open**. For `cooldown_seconds`, new attempts are not sent. The breaker returns the **last real upstream error** (status, type, message) with fallbacks allowed. It does not invent a `circuit_open` error unless no failure has been stored yet (the calls are still in flight; see concurrency).
- **half-open**. After the cooldown, the provider-level and model-level circuits allow one probe (`max_probes` applies to the model half-open window and to the in-flight cap once the circuit is already degraded). Success closes the circuit. A failed probe opens it again for a full cooldown. A probe that never returns stops blocking new probes after one cooldown.

A success clears that circuit's failure count. A success that was already in flight when a failure marked the model degraded still clears that degradation. A circuit that is already hard-open stays open when the success was admitted before the open. Failures recorded on this same request's attempt trail do not leave the model degraded once the request itself succeeds. A failure admitted before a newer counted failure does not add another failure and does not clear the newer open. Cancellation is not a failure. An error the breaker itself replayed is not counted again, so the cooldown is not pushed out by skips.

## Granularity

| Failure | Circuit | Why |
| --- | --- | --- |
| Connection failure (`provider_connection_failed`, peer closed before the first response byte) | whole provider | the same path is dead for every key and model |
| Timeout, HTTP 500 / 502 / 503 / 504 / 529 | that model on that provider only | other models on the provider are left alone. One of these statuses whose body mentions a rate limit is still this model, not a key. Any other 5xx is outside `ClassifyFailure`'s transient set and is not counted |
| HTTP 429, only when `count_rate_limit` is true | provider + model + key | status 429 only. The other keys keep serving |
| 4xx (bad request, auth, quota, unknown model, …), cancellation, unrecognised errors | not counted | not an upstream outage |

Key selection runs after `PreLLMHook`. The plugin puts open key ids on `bifrost-circuit-skip-key-ids`, and core skips those keys. A key the caller pinned is not silently replaced: if that key's circuit is open, the attempt replays its last error and the fallback chain runs. When every configured key that can serve the model is open, the attempt replays one of those real errors and does not call the upstream.

## Concurrency

A healthy upstream has no concurrency cap (`max_inflight` defaults to 0).

Attempts admitted **after** the degradation are held to `max_probes` in flight (default 1) when either:

- a counted failure has been recorded but the threshold is not reached yet, or
- a **streaming** call has produced no first byte for `slow_threshold_seconds` (default 10). The stream stops counting as hung once its first chunk arrives. A non-streaming call is never classified slow because its total duration exceeded that threshold, and it does not degrade the model or fill the probe cap.

Requests already in flight when the failure was recorded do not count toward that cap.

`max_inflight` is a hard cap on the primary target only (fallback index ≤ 0), including while the upstream looks healthy. It does not apply to fallbacks. When the primary is shed by the cap, the fallback still runs, and the client sees the fallback's result rather than the primary's synthetic 503. The cap is the only limit on a burst that starts at the same moment the outage starts, before any failure returns. Without it, that first wave still reaches the upstream: the breaker cannot know the upstream is dead until a call comes back.

## Config

```json
{
  "plugins": [
    {
      "name": "circuitbreaker",
      "enabled": true,
      "config": {
        "failure_threshold": 2,
        "cooldown_seconds": 15,
        "slow_threshold_seconds": 10,
        "max_inflight": 0,
        "max_probes": 1,
        "count_rate_limit": false
      }
    }
  ]
}
```

Omitted fields use the defaults. `slow_threshold_seconds: 0` disables the streaming first-byte signal. `max_inflight: 0` means no cap on the primary. `count_rate_limit` defaults to false. Reloading the plugin builds a new breaker and drops open state.

`transports/go.mod` pins the published `core v1.15.2`, which does not contain `BifrostContextKeyCircuitSkipKeyIDs`. A local build has to run `make setup-workspace` (it writes the gitignored `go.work`) and then `make build LOCAL=1`. `make build` without `LOCAL=1` turns the workspace off and compiles against the published core, which does not build this tree.

The plugin runs in the builtin group after governance, routing and the semantic cache. A cache hit is not an upstream success, and a request that fails auth is rejected first. A skipped attempt is not sent upstream. The fallback attempt runs the rest of the plugin pipeline.

## Limitations

- No Prometheus metrics. Open, close and probe are info logs.
- No UI. The enterprise Circuit Breaker page is the header-policy feature.
- Half-open probes: the provider circuit is always single-flight. A key circuit re-enters the pool when its cooldown ends and is not single-flight. A 429 is fast, so a small burst after cooldown reopens that key immediately.
- Timeouts are per model, not per provider. One hung model does not block the provider's other models. If the whole host stops answering, each model crosses the failure threshold on its own. A streaming call can also be shed by the first-byte threshold. A non-streaming call is not treated as hung because of its total duration.
- Client cancellation is not counted. An upstream timeout (`RequestTimedOut`) is a model failure.
- Connection failures cover the whole provider.
- A skip replays the error that opened the circuit. It is not refreshed until the next probe.
- Without `max_inflight`, a simultaneous burst that leaves before the first failure returns still reaches the upstream.

## Cost on the request path

Plugin disabled: not in the plugin pipeline. Key selection does one extra context lookup, finds nothing, and allocates nothing.

Plugin enabled, upstream healthy: the pre-hook takes one mutex, looks the circuit up, and records one in-flight mark. When the attempt ends and that model has no failures and nothing else in flight, the entry is removed, so distinct model names do not accumulate. The key list is not read unless some key circuit is open. A stream that already produced a byte and then drops is counted for that model only, not for the whole provider.

# CF-Workers-TGProxy

Cloudflare Workers 的 Telegram Web/MTProto WebSocket 代理中继（KWS Lanes）。

[`telegram_webproxy.js`](./telegram_webproxy.js) 是一个单文件 Cloudflare Workers 实现：它扮演 Telegram 官方 Web Proxy（td web-proxy）后端，把客户端（Desktop / Android）在隔离 webview 里发起的 WebSocket lanes，直接转接到 **Telegram Web K 自己的 KWS 通道**（`kws{dc}[-1].web.telegram.org/apiws`）。

它不再依赖一套独立的 MTProxy / middle proxy 后端：Worker 在本地解开客户端 MTProto 传输层的 obfuscation，再用自己生成的随机密钥重新封一层，拨 Telegram 官方的 Web K 入口。内层 MTProto 载荷始终由客户端端到端加密，Worker 不接触、也不做 mtp 层加解密。

## 本 Fork 的改动（brucelau1987cn）

在上游 `e565c57` 基础上做了以下改动，协议与 wire 格式不变，可直接覆盖原 Worker：

1. **session token 自动续期（修复长连接掉线）**：上游页面只在建立会话时拿一次 token（5 分钟有效），之后新开任何一条 lane 都会因 token 过期被拒，进而让整个代理会话失败。现在页面每 `SESSION_TTL / 3` 自动用旧 token 换新 token（新开的 lane 使用新 token，已建立的 lane 不受影响）；服务端允许**过期未超过一个 TTL** 的 token 仅用于换新，不能用于开 lane。
2. **lane 握手失败不再拖垮整个会话**：新 lane 在打开前失败时，只结束这一条 lane 并通知客户端重试，不再关闭整个代理会话。
3. **请求体上限**：`POST /api/v1/session` 只读取最多 1 KB（先看 `Content-Length`，再按流式读取截断），避免超大请求体打满 isolate 内存。
4. **上行在途字节全局上限**：单 isolate 内所有 lane 的上行在途数据合计不超过 `UP_INFLIGHT`（默认 16 MB），超过的 lane 以 `1008` 关闭。
5. **结构化日志**：设置 `DEBUG=1` 后输出 JSON 行日志，便于排障（事件见下表）。
6. **参数可配置**：聚合窗口、TTL 等可通过环境变量覆盖（见「当前配置」）。
7. **工程化**：`wrangler.toml.example`、GitHub Actions（CI + 手动部署）、vitest 单元测试（`npm test`）。
8. **性能微优化**：分帧时复用 `DataView`，减少每帧的对象分配。
9. **修复 `2b928d5` 引入的线上故障**：该提交误把 `new DataView(delta.buffer)` 写成了 `new DataView(delta)`。这种写法在 Node 和浏览器里合法，单测全部通过，但 Cloudflare 运行时的 `DataView` 只接受 `ArrayBuffer`，线上会在第一个上行包转发成功后抛出 `First argument to DataView constructor must be an ArrayBuffer` 并关闭该 lane，代理实际不可用。现已改回，并增加一条扫描源码的回归测试。**部署后请务必用真实客户端或端到端探针验证握手，单测通过不代表线上可用。**
10. **可选的状态面板**：设置 `PANEL_PATH` 绑定后，访问该路径可查看本实例的活跃连接、累计流量、线路自检结果和全站请求统计；不设置时面板完全不存在（任何路径都是 404）。详见「状态面板（可选）」。

未改动的设计取舍：会话租约（lease）仍是 isolate 本地状态，不使用 Durable Object。多 isolate 下 `DELETE /api/v1/session` 只保证断开落在同一 isolate 上的 lane。

### 部署

```bash
cp wrangler.toml.example wrangler.toml
npx wrangler secret put SECRET   # openssl rand -hex 16
npx wrangler secret put BOOT     # openssl rand -hex 24
npx wrangler deploy
```

`compatibility_date` 需 **≥ 2026-04-07**：代码用 `accept({ allowHalfOpen: true })` 让代理两侧各自完成关闭握手，更早的日期会退回自动应答 Close 的行为。

### 日志事件（`DEBUG=1`）

| 事件 | 字段 | 含义 |
| --- | --- | --- |
| `session_create` | `renew` | 建会话或续期成功，`renew=true` 表示续期 |
| `session_denied` | `why` | 鉴权失败或请求体非法 |
| `session_delete` | | 客户端注销会话 |
| `lane_open` / `lane_close` | `sid`、`code` | lane 建立 / 关闭（`code` 为关闭码） |
| `dial` | `host`、`ok` | 拨号 KWS 结果，每次尝试一行 |
| `dial_fail` | `dc`、`media` | 所有 KWS 入口都拨不通 |
| `upstream_closed` | | Telegram 侧主动断开 |
| `credit_exceeded` | `sid`、`n`、`inflight` | 单 lane 信用或全局在途上限被突破 |

### 状态面板（可选）

面板路径由绑定 `PANEL_PATH` 决定，源码和本仓库都不包含真实路径。不设置该绑定时，面板相关的所有地址一律 404。

| 绑定 | 类型 | 必需 | 用途 |
| --- | --- | --- | --- |
| `PANEL_PATH` | 明文 | 是 | 面板路径，例如设为 `xxxxx` 后访问 `/xxxxx`。4–64 个字符，以字母或数字开头，其余可用字母、数字、`-`、`_`，保存时转为小写 |
| `CF_ANALYTICS_TOKEN` | Secret | 否 | Cloudflare API Token，权限只需 `Account Analytics Read`。设置后面板才有「全站统计」 |
| `CF_ACCOUNT_ID` | 明文 | 否 | Account ID，与上一项配套 |
| `PANEL_SCRIPT` | 明文 | 否 | Worker 名称，统计查询按它过滤，与上一项配套 |
| `PANEL_DB` | D1 | 否 | 一个 D1 数据库，用来汇总各个运行实例的当前连接。不设置时「当前连接」只统计当前运行实例 |

路径下的几个地址：

- `GET <面板路径>`：页面本身。响应带 CSP（脚本使用一次性 nonce）、`no-store`、禁止被嵌入框架、`noindex`。
- `GET <面板路径>/stats`：当前连接、流量和事件计数。设置了 `PANEL_DB` 时，是最近 90 秒内有活动的各个运行实例的合计；每个运行实例在有连接打开时每 20 秒把自己的一份快照写入 D1。未设置时只统计回应本次访问的那一个运行实例，数值偏小或归零属于正常现象。
- `POST <面板路径>/selftest`：从本实例向 Telegram 发起一次真实的 `req_pq_multi` 握手，验证「Worker → Telegram」是否通畅。两次调用至少间隔 3 秒，只接受 POST。
- `GET <面板路径>/account`：Cloudflare 的全站统计，约延迟 1–2 分钟，结果缓存 20 秒。

统计用的 Token 只能读分析数据，用它读取或修改 Worker 代码、配置的请求都会被 Cloudflare 拒绝。请使用难以猜到的路径，知道路径的任何人都能看到这些统计数字。

使用 `PANEL_DB` 需要先建库建表，D1 免费额度足够（每天 10 万行写入、500 万行读取）：

```sql
create table if not exists live (iid text primary key, updated integer not null, stats text not null)
```

**改页面脚本后请用真实浏览器打开一次。** 单测在 Node 里只执行页面函数，不会解析页面内嵌的脚本。页面源码写在一段模板字符串里，其中的反斜杠会被吞掉，例如正则 `/\/+$/` 到了浏览器就变成 `/ /+$/`，整段脚本随之语法错误，页面只剩「加载中…」，而所有接口测试仍然全部通过。仓库里有一条测试会把内嵌脚本交给 `new Function` 解析，但布局、柱子高度这类问题仍只有截图能发现。

## 部署后验证（必做）

单元测试跑在 Node 上，覆盖不到 Cloudflare 运行时的差异。每次部署后用真实流量验证一次完整握手：

```bash
TGPROXY_HOST=你的域名 TGPROXY_SECRET=你的密钥 npm run probe
```

脚本模拟客户端页面：拉 bridge 页 → 建会话 → 向 DC1 / DC2 / DC4 各开一条 lane 发混淆的 `req_pq_multi`，要求每条都收到回显了本地 nonce 的 `resPQ`，再验证 token 续期、伪造 token 被拒、会话注销。全绿输出 `"result": "PASS"` 且退出码为 0。

## 核心能力

当前代码主线包含：

- td web-proxy 页面：nonce + 严格 CSP，仅允许 `frame-ancestors http://127.0.0.1:*`
- Android 应用内 web-proxy 桥（`globalThis.TelegramWebProxy` 双向 postMessage）
- 多 lane WebSocket 复用：子协议 `tproxy-lane-v1.<token>.<sid>`
- MTProto 传输层 obfuscation 重签（mode `0xef` / `0xee` / `0xdd`，DC `1..5`，media 标志）
- 拨号 Telegram 官方 KWS 端点，子协议 `binary`
- HMAC 签名的 bootstrap / session token，以及按会话的 lease 记账
- 上行 / 下行小包汇聚（`upPack = 20KB`、`dnPack = 32KB`、`dnMs = 1ms`）
- 显式关闭 WebSocket 压缩协商

## 代码主路径

```mermaid
flowchart LR
  TG["Telegram Desktop / Android"] -->|webview 加载 web-proxy 页面| P["Worker 页面 (nonce CSP)"]
  P -->|postMessage 端口| L["lanes: 每条流一条 WebSocket"]
  L -->|"tproxy-lane-v1.token.sid"| WS["/api/v1/ws"]
  WS --> S["mkSession → mkStream"]
  S -->|"解 obfuscation (AES-CTR)"| RK["mkHead 重新封层"]
  RK -->|"dial wss://kwsN[-1].web.telegram.org/apiws"| KWS["Telegram Web K / KWS"]
```

```text
webview 页面
  → 建立 /api/v1/session（POST，带 bootstrap）
  → 拿到 session token + X-Carrier-Mode: websocket-lanes
  → 按流开 lane：/api/v1/ws + 子协议 tproxy-lane-v1.<token>.<sid>
  → Worker: 解 obfuscation → 重新封头 → 拨 KWS → 中继
```

## 为什么从官方 MTProto 转向 KWS 转换

Telegram 官方的 web-proxy 模型（tproxy）需要一套**独立后端**：客户端连到本地/自建的服务，再经它转发到远端 MTProxy，链路里多一跳、多一套需要自己运维的加解密中转。

本实现把这一整套换掉：

| 维度 | 经 middle/MTProxy 的官方 web-proxy 路径 | 本实现（KWS 转换） |
| --- | --- | --- |
| 后端 | 需自建 MTProxy / middle proxy | 无，Worker 即后端 |
| 传输面加密 | 代理侧承担 mtp 层与 obfuscation | 只落一层 obfuscation（AES-CTR）重签 |
| 出站目标 | 自建中转服务器 | Telegram 官方 `kws*.web.telegram.org` |
| 内层 MTProto 载荷 | 端到端（客户端） | 端到端（客户端，Worker 不接触） |

也就是说，转向 KWS 的关键点是：**Worker 只处理传输层，不处理 mtp 层**。客户端 MTProto 载荷原样透传，Worker 只对 64 字节 obfuscation 头做一次解、一次重签，再走 Telegram Web K 用的同一入口，边缘可达性与线路质量都直接吃官方域名。

## 性能理论上提升多少倍

> 以下为基于当前代码路径的**理论模型**（标记 `[推断]`），不是本仓库的实测基准。

- **数据面加解密量下降**：相对"经 middle/MTProxy 转发"的路径，本实现每包只做一次 obfuscation（AES-CTR，128-bit 计数器）重签，而不是在代理侧再承担 mtp 层的加解密。数据面 AES 块操作量约降到一半量级 `[推断]`。
- **少一跳 RTT**：去掉自建中转服务器，客户端 → CF 边缘 → Telegram KWS。`[推断]`
- **小包汇聚**：上行 `upPack = 20KB`、下行 `dnPack = 32KB` + `1ms` 观察窗，把高频 tiny frame 压成更少的实际写入。复用 GrainTCP 同一颗 grain 核，其本地回放实测区间为 **1.8x–39.8x**（固定 512B 风暴下约 39.8x，mixed 小包约 1.8–2.0x）。
- **单 isolate 承载**：单会话最多 128 条 lane，无需把整条会话钉在单个 Durable Object 上。

综合到瓶颈场景，理论提升从 **约 2x 起**（仅算加解密 + 去跳），小包风暴场景在汇聚部分叠加后可更高。`[推断]`

## 设计重点

### 1. 多 lane 直接替代 Durable Object

公开的 Workers web-proxy 实现大多用 Durable Object 来维持"单条长连接 / 单份状态"。DO 是单线程且需要路由到固定实例，上限和排队都集中在那个对象上。

本实现改为**按流拆 lane**：

- 每条 Telegram 流 = 一条独立 WebSocket，子协议里带 `sid`
- 所有 lane 仍落在**同一个 isolate**，session / lease 状态是 isolate 内的 `Map`
- 单 lane 上限：`laneMax = 8MB` / `laneItems = 1024`
- 整会话队列上限：`qMax = 32MB` / `iMax = 16384`
- lane 数上限 `128`，已用 sid 上限 `4096`

TG 客户端本身就有多流、并且会自动分流，所以 lanes 让**每条流各自背压、各自排队**，而不是把整条会话压进一个单线程对象。这正是"不需要 DO、TG 侧也感觉不到单连接限流"的设计依据。

### 2. 小包汇聚

上下行各自把连续小块先收进一颗薄核，再尽量并成更少的实际写入：

```text
上传: collect -> bundle -> peer.write()
下载: collect -> bundle -> dnPack 门控 -> ws.send()
```

- `upPack = 20KB`：上行单次合包目标
- `dnPack = 32KB`：下行聚合上限；`>= 32KB` 直接发，`< 32KB` 进核再等门控
- `dnMs = 1ms`：下行 quiet-window，用来决定何时 flush

目的都是削减高频小 `frame` 带来的固定调度成本，而不是再造一层重型队列。

### 3. 鉴权与租约

- 页面只下发一次性 `nonce` + 短期 `bootstrap`（`mkBoot`，2 分钟）
- `POST /api/v1/session` 校验 bootstrap 后签发 `session` token（`mkSess`，5 分钟）
- 每个 session token 对应一份 `lease`，记录 `active` / `used` sid、过期与删除状态
- `DELETE /api/v1/session` 置 `lease.deleted`，后续 lane 直接 `409`/关闭
- token 为 HMAC-SHA256 截断签名，签名/比较走常量时间

### 4. 页面隔离

- 页面 CSP `default-src 'none'`、`sandbox allow-same-origin allow-scripts`、`frame-ancestors http://127.0.0.1:*`
- `/api/v1/ws` 若带 `Origin` 头，必须与自身同源，否则拒绝

### 5. 禁用 WebSocket 压缩协商

握手响应里显式把 `Sec-WebSocket-Extensions` 置空。relay 主线传的是原始 TCP 字节流（内部多为 TLS/HTTP2 等高熵数据），在 Worker 这层再做 WS 压缩换不来稳定收益，反而抬高热路径 CPU，因此按负优化处理。

## 当前配置

| 变量 | 意义 | 默认值 |
| --- | --- | --- |
| `dnPack` | 下行聚合上限 | `32 * 1024`（`DN_PACK`） |
| `upPack` | 上行合包目标 | `20 * 1024`（`UP_PACK`） |
| `dnMs` | 下行 quiet-window | `1`（ms）（`DN_MS`） |
| lane 上限 | 单会话并发 lane 数 | `128` |
| `laneMax` / `laneItems` | 单 lane 字节 / 条数上限 | `8MB` / `1024` |
| `qMax` / `iMax` | 整会话字节 / 条数上限 | `32MB` / `16384` |
| bootstrap TTL | 一次性接入 token | `2` 分钟（`BOOT_TTL`） |
| session TTL | 会话 token，页面每 1/3 TTL 自动续期 | `5` 分钟（`SESSION_TTL`） |
| `UP_INFLIGHT` | 单 isolate 上行在途字节合计上限 | `16` MB |
| KWS 端点 | Telegram Web K 出站 | `kws{1..5}[-1].web.telegram.org/apiws` |

## 密钥配置

| 绑定 | 意义 | 要求 |
| --- | --- | --- |
| `SECRET` | 代理密钥：AES-CTR 传输密钥派生 + `?bridge=` 能力签名 | `32` 位 hex，或 `dd` / `ee` / `ef` 前缀 + 32 位 hex（共 `34`）；字符集 `0-9a-f`；大小写不敏感，建议小写 |
| `BOOT` | bootstrap token：签发 bootstrap / session，并内联进下发页面 | 仅要求非空，建议 ≥ `16` 字符随机串 |

生成命令：

| 目标 | 命令 | 输出 |
| --- | --- | --- |
| `SECRET` | `openssl rand -hex 16` | `32` 位 hex |
| `SECRET`（带前缀） | `printf 'dd%s\n' "$(openssl rand -hex 16)"` | `34` 位 hex |
| `BOOT` | `openssl rand -hex 24` | `48` 位 hex |

`openssl rand` 走系统 CSPRNG，是真随机。任一绑定缺失，`mkCfg` 直接抛错，`/health` 会返回 `500` 而不是 `{"ok":true}`。

## 路由

| 路径 | 方法 | 说明 |
| --- | --- | --- |
| `/` | `GET` / `HEAD` | 校验 bridge 签名后下发 web-proxy 页面 |
| `/health` | `GET` | `{"ok":true}` |
| `/api/v1/session` | `POST` | 建会话，返回 session token |
| `/api/v1/session` | `DELETE` | 注销会话 |
| `/api/v1/ws` | `GET` | lane WebSocket（需 `Upgrade` 与正确子协议） |

## 文件

| 文件 | 说明 |
| --- | --- |
| telegram_webproxy.js | Worker 主实现：页面 / session / lane / obfuscation / KWS 中继 |
| wrangler.toml.example | Cloudflare Workers 部署配置模板 |
| test/worker.test.js | 单元测试（分帧、令牌、AES-CTR、分帧器、HTTP 路由、Cloudflare 运行时兼容性检查） |
| .github/workflows | CI（`ci.yml`）与手动部署（`deploy.yml`） |

## 访问优化（CNAME / SaaS 优选）

- 使用**自有域名 + CNAME**，或直接走 Cloudflare **SaaS（自定义主机名）优选**，以获得更好的接入体验。
- 参考实现中曾出现第三方线路（非官方 `web.telegram.org` 域名）导致边缘层 `1034` / `403`；换成官方 web 域名后恢复正常，因此**优先使用 Telegram 官方 web 域名与稳定的自有 CNAME / Custom Domain**，避免依赖质量不稳定的中间线路。

## 相关链接

- 开源协议：[GPL-3.0](./LICENSE)
- 频道 / 交流群组：<https://t.me/Enkelte_notif>
- Telegram Desktop（tdesktop）：<https://github.com/telegramdesktop/tdesktop>
- Telegram Android（DrKLO）：<https://github.com/DrKLO/Telegram>
- Telegram tproxy-server：<https://github.com/telegramdesktop/tproxy-server>

## Stargazers over time

<a href="https://www.star-history.com/?repos=toicf%2Fcf-workers-tgproxy&type=date&legend=top-left">
 <picture>
   <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/chart?repos=toicf/cf-workers-tgproxy&type=date&theme=dark&legend=top-left" />
   <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/chart?repos=toicf/cf-workers-tgproxy&type=date&legend=top-left" />
   <img alt="Star History Chart" src="https://api.star-history.com/chart?repos=toicf/cf-workers-tgproxy&type=date&legend=top-left" />
 </picture>
</a>
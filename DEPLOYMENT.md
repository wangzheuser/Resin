# 本机 Resin Docker 部署

## 平台出口筛选标识（2026-11-19）

本机镜像版本为 `local-egress-labels`，镜像 ID 为 `sha256:d4eb5d373c522feb416d53cf748a0e14b263f51f4b97446e05785bf74fd3755a`。镜像为 Linux amd64，构建参数为 `VERSION=local-egress-labels`、`GIT_COMMIT=6de32cf-local`。平台列表按实际规则显示本地公开名单或 IPQS，并单独列出缺少判定数据的出口。本次发布沿用原卷，SQLite 结构为 state 9/cache 4。

验收时健康和就绪检查均返回 200，原有 21 个订阅可读。中英文卡片、两个预设及实时预览通过。无 IPQS 密钥时，`LowRisk` 返回 503。重启复测后 `PublicLists` 恢复 2 个可用出口，真实 HTTPS 代理返回 200；抽查一条节点的实际出口与分配记录一致，另一条出现不一致。出口筛选依据是节点的复测记录，实际链路的一致性仍有缺口。

如需恢复上一版，执行 `docker tag resin-local-rollback:egress-labels-20261119 resin-resin`，再执行 `docker compose up -d --no-deps --no-build resin`。恢复标签对应部署前的 `local-public-egress` 镜像，回退此版本可直接复用原卷。

## 公开数据出口筛选

本地镜像版本为 `local-public-egress`。数据源状态位于 `GET /api/v1/egress-intel/sources`，快照保存在现有缓存卷的 `public-egress` 目录，SQLite 结构维持 state 9/cache 4。部署后的分类预览需核对数据版本、IPv4/IPv6 覆盖和实际入池情况。

回退到 `resin-local-rollback:public-egress-20261118` 前，先停用新增平台的调用方，并删除本次新建的 `ResidentialCandidate`、`PublicLists` 或恢复受影响的原平台规则。旧程序会忽略这两个新增 JSON 条件，保留专用平台直接回退可能放宽选路。核对新加入的其他平台后，用下文的本地镜像标签回退方式只重建 Resin，复用原卷。部署前的一致性备份保存在本地受限目录 `.codex-artifacts/public-egress-20261118T134131Z`。

## 出口 IP 分类

本地部署使用 `docker compose build resin` 和 `docker compose up -d --no-deps --no-build resin`。可选的 `RESIN_IPQS_API_KEY` 从本机 `.env` 注入。未配置密钥时，已有订阅可继续代理，需分类的专用平台会等待检测数据。

该版本从 state 8/cache 3 升级到 state 9/cache 4。回退前先让调用方停用专用平台，保存本次升级后的 SQLite 一致性备份，并记录这些平台的 ID。停 Resin 后，在事务里移除本次新建的专用平台或恢复旧规则，再按 `internal/state/migrations/state/000009_platform_egress_filter.down.sql` 与 `internal/state/migrations/cache/000004_egress_intel.down.sql` 降级，将相应 `schema_migrations` 版本恢复到 8 和 3。通过完整性检查后，用 `resin-local-rollback:egress-classification-20261118` 恢复本地镜像，只重建 Resin 并复用原卷。升级和降级已在 SQLite 副本演练。

核查日期：2026-09-29。工作目录为 `E:/projects/github_projects/Resin`，Compose 项目名和服务名均为 `resin`。

## 操作入口

在上述目录使用 PowerShell，Compose 自动按顺序读取 `docker-compose.yml`、本机 `docker-compose.override.yml`，变量来自本机 `.env`。

```powershell
# 配置检查（不输出秘密）
docker compose config --quiet
# 状态查询
docker compose ps resin
docker inspect resin --format '{{.State.Status}}|{{.State.Health.Status}}|restart={{.RestartCount}}|oom={{.State.OOMKilled}}|image={{.Image}}'
# 版本发布：先记录旧镜像 ID 并添加本地恢复标签，然后构建和更新目标服务
docker compose build resin
docker compose up -d --no-deps resin
# 活性检查
curl.exe --noproxy '*' --fail http://127.0.0.1:9200/healthz
```

监听端口保持宿主 `0.0.0.0:9200` / `[::]:9200`。这是现有局域网代理入口的业务例外，本次不调整暴露和防火墙；下次修改监听地址或访问范围时复核。

## 数据与恢复

本机覆盖文件绑定既有外部卷，部署前后须确认名称一致：

| 卷 | 容器路径 |
| --- | --- |
| `resin_restore_20260831_163016_cache` | `/var/cache/resin` |
| `resin_restore_20260831_163016_state` | `/var/lib/resin` |
| `resin_restore_20260831_163016_log` | `/var/log/resin` |

`.env`、覆盖文件和运行数据保持本地，不进入提交。程序回滚复用原数据卷，不运行 `down -v`。

2026-09-29 修复前镜像保留为 `resin-local-rollback:tls-close-20260929`，ID 为 `sha256:f1bb3303187f1cd5d7a5f9889ea2af70485a42c805e06cac983e0af3833af187`。恢复旧程序入口：

```powershell
docker image inspect resin-local-rollback:tls-close-20260929 --format '{{.Id}}'
docker tag resin-local-rollback:tls-close-20260929 resin-resin
docker compose up -d --no-deps --no-build --force-recreate resin
```

此入口未在在线服务执行回滚演练。独立副本已验证源码恢复会重新触发握手泄漏测试失败；不能将源码副本恢复等同于在线业务恢复。

## 验收与观测

每次发布检查容器健康、重启次数、OOM、日志，以及带新 UUID 的真实代理请求；凭据由本机 `.env` 读入，不能写入测试输出。`/healthz=200` 表示进程存活，`/readyz` 还检查健康出口比例；2026-09-29 的就绪基线为 503（健康节点比例低于 10%），不能据此宣称所有出口可用。

2026-09-29 发现 sing-box 1.12.21 的非复用 VLESS/VMess/Trojan TLS 和 WebSocket/HTTP Upgrade 拨号失败会丢失底层连接；HTTP/SOCKS 出站握手的阻塞读取也不响应 context 取消，真实 HTTP 节点曾使 CONNECT 建立持续约 81 秒。Resin 在这些分支按单次拨号记录原连接，失败或取消时释放，成功时移交原协议连接；当时复用传输及 WebSocket early-data 路径保留原有生命周期；同日后续 Early Data 修复已将其握手纳入连接跟踪，见下文。HTTP 出站拨号以及 CONNECT/SOCKS5 建立阶段采用最多 15 秒的预算（已有更短期限仍生效），预算覆盖早期握手和故障切换，不限制成功建立后的长流。根因、测试输出、镜像和每小时计数记录在本地 `.codex-artifacts/tls-close-fix-20260929/`。

宿主 Docker Backend 是共享进程，其 Bound/Handles 需结合容器内 TCP、连接创建时间和本轮新增连接判断。发布前遗留的固定 CLOSE_WAIT 不算新增泄漏。修复部署后计数从 0 开始，累计 12 次每小时有效观测；新增堆积或业务回归时停止计数并重新定位。

连接建立预算耗尽后立即结束本次请求，不再选择下一出口，避免将已过期请求的失败记到尚未尝试的节点。预算内的既有一次故障切换保持有效。

同日小时观测还发现周期探测饥饿：底层并发 Map 按固定桶顺序遍历，每轮达到小批量上限便退出；前部故障节点再次到期后反复占用配额，后部节点的健康信息长期未刷新。周期出口与延迟探测现先收集到期节点，优先探测最久未尝试的节点；出口配额在健康复验和熔断恢复之间轮流分配，单批仅一个名额时也跨轮交替。并发、每轮上限、启动速率、队列去重及原有到期条件保持不变；大池完整扫描仍需要时间，上游不可用不会因调度修复自动恢复。

此次发布前镜像保留为 `resin-local-rollback:probe-fairness-20260929`，ID 为 `sha256:4af2cc87435b3e38e268e2d369f4be5ea3c357fa376d53bccefca7dab0603305`。按前述回滚入口替换恢复标签可恢复上一个握手清理版本；公平调度的独立源码副本回滚和回归证据保存在 `.codex-artifacts/tls-close-fix-20260929/probe-fairness/`。在线镜像回滚尚未演练。

## 2026-09-29 订阅可用性修复

两条订阅存在不同代码缺陷，并叠加旧健康状态恢复缓慢：

- `node.codelove.cc.cd` 使用 VLESS + WebSocket Early Data。HTTP 拨号回调返回连接时提前取消了首次 Write 仍需使用的 context，出现 `operation was canceled`。现在在取消拨号上下文前完成延迟握手；将 WS Early Data 纳入原始连接跟踪，失败或超时关闭底层 socket。已建立流不受 15 秒建连预算限制，其他传输的延迟写入行为保留。
- “十年-github”的 47 个节点使用 VLESS XHTTP。部署前出口复测已恢复 47/47，故不能将恢复归因于 WS 补丁。实际 CONNECT 流量揭示另一个问题：客户端收到完整响应后关闭连接，HTTP/2 的私有 `http2: response body closed` 错误被当成失败，连续两次导致节点熔断。现在将该明确的本地 Body.Close 信号识别为正常关闭；无返回流量、异常 EOF 和流重置仍保持失败。
- 初始十年订阅有 20 个节点没有出口探测尝试记录。大池约 1.9 万节点，探测并发 4、每轮出口批量 2、每轮间隔 13–17 秒，恢复扫描较慢。本次通过有限并发复测刷新状态，未提高调度并发或改变订阅内容。

最终运行镜像：`sha256:354e6fe8aa905f9947e4d6f22805147a69ab77b1d708b4dea4d15b08b2e6c752`。源码基线 `f697d444630aa531b3d36cb719f2619be7500c60` 加本次未提交补丁。WebSocket 节点全量首轮 1659/1703 成功，其余 44 个分两轮重试后全部曾通过；两项修复最终部署后再抽样 32/32。XHTTP 最终镜像首轮 45/47，失败的 2 个重试均通过。最终 API 健康快照为 WS 1703/1703、XHTTP 47/47，该数字是实测时状态，后续会随网络和实际请求变化。

两种协议各通过 HTTP 204、HTTPS 204、HTTPS Cloudflare trace 200（含有效出口 IP）验证，实际路由哈希核对一致；6 条代理日志均 `net_ok=true`，关闭客户端后样本节点失败计数为 0、未熔断。临时平台已删除并核对原有平台集合。最终业务测前一次尝试有 1 个 XHTTP HTTP 请求 15 秒超时（502），随后复验成功；该轮证据保留，未记作成功。`/healthz=200`、`/readyz=200`、重启 0、OOM=false；原数据卷和其他 8 个容器 ID 均保持一致。

验证：默认 `go test ./... -count=1 -timeout=90s`、全部构建标签的 `go vet`、带全部标签的 outbound/netutil/proxy 专项测试均通过；专项测试排除了已有的两个 WireGuard 用例，分别涉及关闭阻塞及测试域名 NXDOMAIN，因此不声称所有带标签测试无条件通过。独立副本恢复 4 个生产文件后原回归重新失败，在线源码保持修复。

本次之前的镜像保留为 `resin-local-rollback:early-data-20260929`（`sha256:423704af7aa59a04878b1bac60422e690463f15cb6ffe2a172de4daabd676f71`）。本地恢复脚本 `.codex-artifacts/early-data-fix-20260929/ROLLBACK_DEPLOY.ps1` 校验镜像后仅重建 resin 并复用现有卷；该在线回滚入口未执行演练。`ROLLBACK.sh` 仅恢复隔离源码副本，已演练，不能等同于在线镜像恢复验证。完整补丁、原始哈希和证据位于 `.codex-artifacts/early-data-fix-20260929/`。

历史待整改：当前 Compose 使用本地可变镜像名 `resin-resin`，Windows 目录与 Linux `/opt/docker_projects` 规范不同。每次发布保存实际镜像 ID、源码哈希和原镜像恢复标签；下次部署方式迁移时复核固定镜像引用，保留本机目录和现有卷身份。Docker Desktop 重启影响其他项目，需要单独确认。

## 2026-09-29 订阅状态与限速复测

本次以 `e55f9ea9b17d0bc7b11e59ea15dfd0ee89218e76` 加工作区补丁构建，构建标识 `e55f9ea-subscription-health-local`，运行镜像为 `sha256:770172cab77801e94a9b657dd02cd7ef0f1b1743caeb3c5758dd1f444372d5f7`。补丁、源码哈希、实施方案及验证记录保存在 `.codex-artifacts/subscription-health-fix-20260929/`。

- 订阅响应保留原健康数，并新增待测、连接失败/熔断、构建失败、禁用、超过 24 小时未测及最近出口探测时间。健康/待测/失败/构建失败/禁用互斥覆盖总数，陈旧数独立计算。健康数仍表示缓存的可路由状态，受熔断阈值影响，可能与某轮复测成功数不同。页面将订阅更新状态明确标为拉取正常或解析正常。
- 普通 TLS 在出站构建时将不支持的 uTLS 指纹退回标准 TLS。支持集合对应固定的 sing-box 1.12.21；升级该依赖时复核。原始 JSON、节点 hash、证书验证、SNI、ALPN 和 Reality 严格校验保留。对已入库的 674 个 `unsafe` 节点，部署后 674/674 创建出站，原构建错误归零；这不表示它们均能联网。
- 新管理接口：`POST /api/v1/subscriptions/{id}/actions/probe-egress` 启动；`GET /api/v1/subscriptions/probe-job` 查询最近任务；`DELETE /api/v1/subscriptions/probe-job/{job_id}` 取消。接口使用既有管理员认证。全局仅一个活动订阅任务，重复启动同一订阅返回当前任务，另一个订阅返回 409。
- 复测逐项进入既有工作线程和启动限速器，保留当前并发 4、后台公平扫描、启动间隔及超时；未创建出站和已移除节点计为跳过。取消不增加节点失败计数。任务只在内存保留至下一任务或进程重启，不改变数据库结构。

验收：默认 Go 全量测试、部署标签专项测试及 go vet 通过，专项沿用跳过两个既有 WireGuard 环境用例；前端类型检查/构建、现有测试和变更文件 lint 通过。全站 lint 的既有其他页面错误记录在诊断目录，未作无关修整。独立源码副本执行 `ROLLBACK.sh` 后重新触发两项基线回归失败，主工作区保留修复；这是源码恢复验证，不是在线镜像回滚演练。

部署后全部订阅分类计数校验通过，任务重复启动、冲突、取消和完成均经过真实 API 验证。首轮 node3 为 3/20 成功，node2 为 27/64；同时旧辅助程序也出现 TCP 超时，旧/新路径均有成功与失败，不能将此前健康数或早先高成功率当成这一时刻的实际可用率。首轮代理业务验证失败已保留；随后 WebSocket、XHTTP 的 HTTP 204、HTTPS 204 和 Cloudflare trace 200（有效出口）共 6 项全部通过，实际路由节点核对一致，关闭客户端后失败计数为 0，临时平台已移除并核对原集合。

后续完整复验：node2 为 63/64，node3 从真实页面点击复测得到 20/20。浏览器完成进度、完成和取消操作验证，页面 JavaScript 错误为 0；实际页面入口为 `http://127.0.0.1:9200/ui/subscriptions`。以上是测试时结果，不保证后续上游可用率。

原数据卷、端口和其他容器身份保持不变。旧镜像保留为 `resin-local-rollback:subscription-health-20260929`，ID 为 `sha256:354e6fe8aa905f9947e4d6f22805147a69ab77b1d708b4dea4d15b08b2e6c752`。如需恢复旧程序，执行本地 `.codex-artifacts/subscription-health-fix-20260929/ROLLBACK_DEPLOY.ps1`，该入口校验旧镜像后仅重建 resin 并复用原卷，未在线执行回滚。

## 2026-09-29 订阅更新可靠性发布

当前镜像 `sha256:d1974f8023b34172e509b114df3daabb4bf189c0aa319161363434c9222ff4cc`，版本 `subscription-refresh-local`，基线 `e55f9ea` 加原有及本轮未提交修复。Compose 身份、三个卷、9200 端口保持原值。全局订阅下载代理由本机 `.env` 的 `RESIN_SUBSCRIPTION_PROXY_URL` 和覆盖文件注入，为 `http://host.docker.internal:7890`；普通节点前置平台配置独立。

统一刷新并发为全局 4、同来源主机 2。失败退避、真实错误响应及 cache.db 刷新历史已部署；默认 auto，页面可选 direct/platform/external_proxy。state.db 从 7 升到 8，cache.db 从 2 升到 3。

本地证据目录 `.codex-artifacts/subscription-refresh-fix-20260929/` 包含原始备份哈希、增量补丁、逐订阅结果、并发 UUID 真实负载和重启记录。首轮 56 个订阅中 55 个成功；free-cloud 上游 DNS/TLS/连接异常保留缓存。首轮后观察至少 20 分钟，随后正常重启验证历史精确恢复。动态 UUID 两轮 857 次中 735 次成功，当前出口池未达到 300 次/分钟目标；readyz 曾因健康出口 IP 比例低于 20% 返回 503，healthz 正常，保留该限制。

回滚旧镜像标签为 `resin-local-rollback:subscription-refresh-20260929`。本次结构迁移后，恢复发布前版本必须先降级数据库，不能仅替换镜像。执行 `python .codex-artifacts/subscription-refresh-fix-20260929/ROLLBACK_DEPLOY.py --check` 完成预检；执行同入口 `--apply` 会仅停止 Resin，导出新增下载配置、刷新历史和完整数据库备份，撤销本次结构，恢复 state 7/cache 2 后启动原镜像。真实数据库副本往返迁移、旧镜像隔离启动已通过，在线回退未执行。

## 2026-09-30 动态 UUID 代理可靠性发布

本轮版本 `proxy-reliability-local`，源码 `e55f9ea-dirty`，镜像 `sha256:c1b88d32ac67ae0e0ecf705f709551c6eacfba7e67f62c424fb56028bf523091`。保留订阅可靠性、节点兼容性和资源清理修复。只重建本机 `resin`，继续从项目工作目录读取 `.env`、`docker-compose.yml`、`docker-compose.override.yml`（项目 `resin`），三个外部卷、9200 端口和 resin_default 网络沿用原值。

- CONNECT/SOCKS5 共用的建连流程仍受总 15 秒预算限制，首次出口使用最多 7.5 秒，留出第二个不同出口的尝试机会。预算覆盖延迟协议握手，成功建立后的流不受该预算影响，整体截止后不会选择或惩罚未尝试节点。
- 普通 HTTP 在 GET/HEAD/OPTIONS/TRACE 无请求体、尚未取得连接时允许一次换出口，单次建连最多 8 秒。已取得连接（可能已部分写入）、带请求体和写操作不重放；成功响应及长流不被建连计时器截断。沿用出口排除、健康反馈及故障切换指标和日志。
- 出口探测在解析出有效 IP 后才清零失败次数、解除熔断、更新成功延迟；HTTP 成功但内容为错误页面不再恢复旧节点。

这些变化不修改订阅原文、节点 hash、前置平台或探测并发配置。temp-1/temp-2 使用 github 平台前置连接，端到端结果受前置节点、末端 HTTP 节点和目标三者影响。仅看 HTTP 类型或宿主直连结果不足以单独归因到末端节点。

证据位于 `.codex-artifacts/proxy-reliability-fix-20260930/`。`REPORT.md`、`VERIFICATION.txt` 和逐次 `load-*.json` 是本轮真实负载、20 分钟观测与正常重启的最终记录；既有 healthz 正常、readyz 因健康出口比例不足返回 503 的区别仍保留。源码行为回归为旧版失败、修复通过、隔离副本回滚后恢复旧行为；后端完整测试、部署标签专项测试、vet 和 Linux proxy/probe race 通过。

本轮没有数据库迁移，保持 state 8/cache 3。恢复入口为 `python .codex-artifacts/proxy-reliability-fix-20260930/ROLLBACK_DEPLOY.py --check`（只读预检），需要恢复本轮发布前镜像时使用同入口 `--execute`。原镜像保存为 `resin-local-rollback:proxy-reliability-20260930`（`sha256:d1974f8023b34172e509b114df3daabb4bf189c0aa319161363434c9222ff4cc`），此回退不执行上一轮 state 7/cache 2 降级。SQLite 一致性备份及原始配置保存在受限的本轮 backups 目录。源码副本回滚已测试，在线镜像回滚未演练。

## 2026-09-30 最小化根治修复与高频代理复验

本轮针对启动刷新风暴、周期刷新阻塞、错误订阅响应被当作成功、Cloudflare trace 解析失败误伤节点，以及订阅列表默认暴露本地原文的问题做最小化修复。周期刷新统一异步入队并按持久化到期时间执行，移除启动时无条件全量刷新；下载响应限制为 16 MiB，auto 出口对 HTTP 200 内容做有效订阅校验后再切换出口；Cloudflare trace 解析失败不增加节点失败计数并保留最近有效出口 IP；订阅列表/详情默认不返回本地订阅原文，详情需要显式 `include_content=true`。

后端 `go test ./... -count=1 -timeout=180s`、`go vet ./...` 通过；前端在 `webui` 执行 `npm run build` 和 `npm test`（3/3）通过。全站 ESLint 仍有既有的 `PlatformMonitorPanel.tsx` 与 `RequestLogsPage.tsx` 问题，本轮未改动；本机 race 重跑因未安装 gcc 未执行。

部署前给旧镜像 `sha256:c1b88d32ac67ae0e0ecf705f709551c6eacfba7e67f62c424fb56028bf523091` 添加恢复标签 `resin-local-rollback:minimal-rootfix-20260930`，随后执行 `docker compose build resin` 和 `docker compose up -d --no-deps --force-recreate resin`。新镜像为 `sha256:6a56209a93070a68995528e46d313c59ae33660eebf958b7a0f2b26fbd4270fb`；三个外部卷、9200 端口和其他容器保持原运行身份。

真实验证：并发 5、动态 UUID 300 次通过 `http://node.{uuid}:<redacted>@127.0.0.1:9200` 请求 Cloudflare trace，289 次 HTTP 200，11 次失败（2 次超时、9 次其他上游/网络错误），总耗时 129447 ms；同一订阅并发刷新 5 次全部 200。服务保持 healthy、无重启、无 OOM。15 分钟 15 个采样点均为 running/healthy，内存 194.6–198.2 MiB，TIME_WAIT=0，panic/fatal/OOM/SQLite locked=0。

订阅状态保持 56 条，其中 55 条 `ok`、1 条 `retry_wait`；缓存节点总数 26574。`free-cloud` 仍保留 41 个缓存节点并展示上游错误，不被误报为成功。默认订阅列表和详情的 `content` 长度均为 0。正常重启后加载 12778 个节点动态状态和 10797 条延迟记录，订阅状态及缓存节点数量不变；重启后额外 5/5 动态 UUID 请求返回 200。`/healthz=200`；`/readyz=503` 仍是健康出口比例不足的既有条件。

回滚入口：恢复前先确认 `resin-local-rollback:minimal-rootfix-20260930`，再执行 `docker tag resin-local-rollback:minimal-rootfix-20260930 resin-resin` 和 `docker compose up -d --no-deps --force-recreate --no-build resin`。本轮没有执行在线回滚；源码副本回滚已由 `.codex-artifacts/minimal-rootfix-20260930/ROLLBACK.sh` 验证。完整命令、输入、字面输出和哈希位于 `.codex-artifacts/minimal-rootfix-20260930/VERIFICATION.txt`。

## 2026-12-10 US 资源优化发布

- 目标：SSH Manager 名称 `us`（`104.168.255.5:22`）；项目目录 `/opt/docker_projects/Resin`；Compose 项目、服务、容器均为 `resin`，业务端口 `9200`。保留 `docker-compose.yml`、`docker-compose.target-egress.yml`、现有 `.env` 及数据卷 `resin_resin_cache`、`resin_resin_state`、`resin_resin_log`。
- Compose SHA-256：主文件 `47c03217dfb2c8d792af3f5f3a9d617aabf3820fffbc78dea4cd80e22b18d85f`；egress overlay `94d91997a00af1627ec4b56fd05e529b7572891a4ff35ecf5550fea1d6d8d3aa`。固定入口 `/opt/docker_projects/Resin/scripts/deploy-resin.sh` 为 4 行，SHA-256 `6bedebf8a3fee5514b289cb4cafd9877bc414bc6d12e2c021816f60d6343a098`；该入口固定 Compose 项目目录、env 文件和 overlay 顺序。
- 源码提交：`c40423361f5eb9a30eda2e472a0f9d72ed6db5be`（`perf/resin-resource-optimization`，已推送至 `origin/dev`）。运行镜像：`sha256:4da7f164c5701c17ad19e51fe3c4fc9d86173d774f037df1f09440c9ee10aba4`。构建归档 SHA-256：`91E6E88FCCCD7B2A2BDBCE6983D8A9F001E32E1DA9F6DB24D67D4B62C4C14573`。
- 资源设置：`GOGC=80`、`GOMEMLIMIT=600MiB`、outbound cache/build/idle `512/4/5m`、HTTP transport idle pools `256/16`、idle timeout `60s`；容器 memory/swap limit `768/1024 MiB`。
- 配置检查与状态查询：`/opt/docker_projects/Resin/scripts/deploy-resin.sh config -q`、`/opt/docker_projects/Resin/scripts/deploy-resin.sh ps`。回滚点：旧镜像 `sha256:5ca8f438c9f75489c4d91a0a383a60939f1bc4d008785ddbcb94171648c7667d`，标签 `resin-local-rollback:resin-resource-optimization-20261210`。只重建 Resin 并复用现有卷：

~~~sh
docker tag resin-local-rollback:resin-resource-optimization-20261210 resin:dev-6de32cff-amd64
/opt/docker_projects/Resin/scripts/deploy-resin.sh up -d --no-deps --no-build --force-recreate resin
~~~

- 观测证据保留于 `/opt/docker_projects/Resin/backups/20261210T084729Z/resource-optimization-predeploy/`。基线 30 个样本：CPU 均值 `7.687%`、内存均值/峰值 `363.25/372.9 MiB`、PID `79`。部署后 15 分钟 91/91 样本被观测器接受：CPU 均值/p95/峰值 `3.328/11.34/15.72%`，内存均值/p95/峰值 `154.504/156.7/156.8 MiB`，PID 固定 `9`；healthz/readyz 全部 200，容器始终 running/healthy，0 重启、0 OOM、0 panic/fatal/SQLite locked。前后窗口未按请求负载归一化。
- 业务验证：经代理访问 `https://example.com` 首批 6/6 成功，观测结束后的最终请求 1/1 为 HTTP 200 且正文匹配。Cloudflare trace 为 6/8；另有 1 次目标返回 403、1 次 curl TLS 错误 35。对应代理 CONNECT 记录为 HTTP 200/net_ok=true；两项目标层结果尚未完全定位，不计作端到端成功。
- 发布时外层 wrapper 另输出 `bash: line 19: 0: command not found`；已核对发布入口 SHA-256 正确且仅 4 行，异常来源 wrapper 未留存。独立健康检查及完整 15 分钟观测通过；下次部署前核查该 wrapper 来源。
- 回滚/观测归档目录：`/opt/docker_projects/Resin/backups/20261210T084729Z/resource-optimization-predeploy/`；其中保留发布前备份和 91 点观测记录。远端临时观测脚本已在汇总采样后移除。


## 2026-12-24 本机第一批可靠性候选验收未通过并回滚

- 仅本机 `E:/projects/github_projects/Resin`，项目/服务 `resin`；入口 `docker compose --project-name resin --env-file .env -f docker-compose.yml -f docker-compose.override.yml`。配置检查后缀 `config --quiet`，状态查询后缀 `ps`，发布/恢复后缀 `up -d --no-deps --no-build --force-recreate --timeout 75 resin`。
- 保留 P1 后修复共享出站描述符所有权及熔断到期反馈，新增匿名诊断和只观察的影子统计。默认/五标签全量测试、Linux 全量 race、两套 vet 最终通过。候选 `964deb38170a-batch1-ccfe1143f520` / `sha256:b1d1976bd2dcdd64a4c84919ccc88ba8c4e3248be0e1abe8373b052548b3f8c2` 已实际构建部署，未提交或推送。
- 候选三轮 30 次实际 HTTPS：23/30 HTTP 200，其中 4 次出口与租约不一致，严格 19/30；另 3 次 504、2 次 TLS EOF、1 次读取断开、1 次读取超时。复用 2/4。未满足 29/30 门槛，未继续后续批次或启用影子选路。
- 候选 631 秒 / 22 次观测 healthz 与主平台全 200，无重启/OOM；全局 503 仍因健康节点比例不足。窗口低流量，不证明繁忙时段或 CPU 问题解决。
- 已真实回滚原 P1 `964deb38170a-p1-c4c16f502791`，精确镜像 `sha256:90b3ea7b9cc90397d53a7c0a84f6fbd3232ee4eb446a473e54665d5d135833cf`，当前容器 `9065ef5ce75c534c96a1e0ad0df57037f9cf869837aaec3e0d994aca8aff46f4`。回滚后 120 秒 / 5 次观测主平台与 healthz 均 200；旧 P1 的同节点也复现出口记录不一致，尚未查明全部网络失败根因。
- `.env`、两个 Compose 文件哈希、原三个外部卷、9200 端口及其他容器 ID 均复核不变；调试监听已恢复持久空配置。无数据库迁移、无订阅/阈值/被动熔断配置修改。Windows 目录与可变镜像标签为历史例外，下一次升级复核固定镜像发布；未变更共享代理、DNS、证书或远端实例。
- 证据与恢复：`E:/temp_agent_dir/resin-batch1-20261224-132103/REPORT.md`、`changes.patch`、`files.json`、`orig/`、`evidence/`。恢复标签 `resin-local-rollback:batch1-20261224` 已核对；`python E:/temp_agent_dir/resin-batch1-20261224-132103/restore_deploy.py --check` 为只读预检，`--execute` 本轮已真实执行并复验成功，当前无需再执行。仓库保留未提交候选源码，不能将其误认为当前 P1 运行源树。


## 2026-12-24 第一批出口一致性续接：候选仍未通过，恢复 P1

- 仅本机 Resin；完成 fresh 出口探测、同 hash 出站换代 transport 缓存及节点/出站实例绑定，本轮改动 9 个 Go 文件（5 个修改、4 个新增）；原 P1/batch1 工作保留，未提交/push。
- 默认/五标签全量、Linux 全量 race、两套 vet 均实际 exit=0；候选 `964deb38170a-egress-13c6ba26a2d5` / `sha256:28d728021473763f2ce84d447a24d45f0b09e248c703bb3a79c034dce49d64dd` 已真实构建、部署。30 次真实 HTTPS 严格17/30（9出口错配、4网络失败），复用4/4；未达29/30门槛，不进入后续批次。P1本轮基线24/30，样本不同不直接归因代码回归。
- 候选22点/约630秒 healthz和主平台全200、全局503，无重启/OOM。额外2节点4次fresh探测2成功2失败，未查明全部一致性/网络根因；低流量CPU不证明繁忙问题或WireGuard已解决。
- 已真实恢复 `964deb38170a-p1-c4c16f502791`，镜像 `sha256:90b3ea7b9cc90397d53a7c0a84f6fbd3232ee4eb446a473e54665d5d135833cf`，当前容器 `4596a5e380f183743303780f6f73eed431bbdc6b7a2f9f84eb5177a8167d1540`。回滚后5点/约120秒目标健康全200，最小真实HTTPS3/3、复用4/4；源码保留候选，与运行P1不同。
- `.env`、两个Compose文件、原三卷和9200不变，debug保持空；无数据库结构/订阅配置/阈值/过滤变更。一次外部Muse容器重建在install前被检测阻断并留存旧/新基线，本轮未操作该项目；部署/回滚期间其他容器身份复核。
- 证据：`E:/temp_agent_dir/resin-egress-20261224-1416/REPORT.md`、`changes.normalized.patch`、`files.json`、`resume-orig/`、`evidence/rollback-executed.json`。目标只读恢复预检：`python E:/temp_agent_dir/resin-egress-20261224-1416/restore_deploy.py --check`；`--execute`本轮已真实完成，当前无需再次执行。


## 2026-12-25 本机最终可靠性修复与验收完成

- 最终版本 `964deb38170a-complete-6ba54bc84641`，精确镜像 `sha256:c33fb9f3929b882f846ecb730abb166a88b6d1c70e0a182a4138e0d70f606e2d`，固定保留标签 `resin-final-accepted:20261225-6ba54bc84641`；当前容器 `2a11f6df11db410ac9d208c0c9615d8d0d52a5ab6f5caa5c8b4fde4be95f3c4c`。源码保留所有未提交工作，未提交/push，未部署远端。
- 完成出站所有权、fresh HTTP1/2出口校准、owner/route快照、冷启动租约及标签边界、gRPC/HTTP2长流生命周期、真正硬setup截止和迟到timing/连接回收。默认/标签全量、Linux race和两套vet最终全通过。
- 最终Default仅用现有Kitty Network、三分机场、proxy.enzonic.com（100G免费）三个来源；只改Default regex_filters，原订阅/其他平台保留，不新增购买。原大池筛选可恢复，但其外部来源漂移/失败风险也会恢复。
- 固定最终配置2h混合负载+15min冷却：468/468成功、0出口错配，136点health/main ready全200、重启0/OOM0；服务器日志468条独立账户全部对齐。正常重建同镜像/profile持久核验后，HTTPS30/30、复用4/4、三轮30并发90/90、SOCKS5 HTTPS8/8。
- 原三个外部卷、9200和.env/Compose SHA不变，debug仍空，无数据库结构迁移/依赖升级。最终SQLite VACUUM INTO备份各库quick_check通过，未声称跨库事务备份。全局ready仍503因健康库存比不足10%，两IPQS平台缺key及显式regex空平台按原限制保留，不降低阈值或清库存造200。
- 报告/累积补丁/原件：`E:/temp_agent_dir/resin-budget-final-20261225-0525/REPORT.md`、`changes-cumulative.normalized.patch`、`cumulative-files.json`、`cumulative-orig/`。程序恢复只读：`python E:/temp_agent_dir/resin-budget-final-20261225-0525/restore_deploy.py --check`；原Default恢复只读：`python E:/temp_agent_dir/resin-budget-final-20261225-0525/reliable_profile.py --restore-check`；对应`--execute`/`--restore`仅需要回退时使用，当前不要无故执行。


## 2026-12-26 US 部署 d8136854

- 源码提交 d81368545076ecee90c016672ffbb59aadac8b07。Linux amd64 镜像 sha256:8a4305c8cc12e0182294520dd1ba74440fa4481ab6ddb6a33b7140f8dc4a8dc9，构建提交标识 d8136854。镜像归档 SHA-256 为 ab7d5e4e5f4eb01321c2039fbe0c05980bfa2c52acf4380ad0e9666dfef5399f。
- 保留 US 原 Compose 项目 resin、主配置与 target-egress overlay、deploy-resin.sh、端口 9200 及原三个卷 resin_resin_cache、resin_resin_state、resin_resin_log。只重建 Resin，其他容器 ID 未变化。
- 发布前在线备份 state、cache、metrics 和 request log 共 4 份 SQLite 数据库，逐一执行 quick_check 并保存 SHA-256。迁移由 state 8/cache 3 升到 state 9/cache 4，dirty=0。备份目录 /opt/docker_projects/Resin/backups/20261226T042746Z-d8136854-us/，目录和敏感备份权限为 0700/0600。旧镜像回滚标签 resin-local-rollback:us-d8136854-20261226，镜像 ID sha256:4da7f164c5701c17ad19e51fe3c4fc9d86173d774f037df1f09440c9ee10aba4。
- 发布前 .env 权限为 0644，已收紧至 0600。没有修改 .env 内容、Compose 文件、overlay 或其他服务。
- 发布后 healthz=200、readyz=200，容器 healthy，重启 0、OOM 0。经 9200 代理请求 Cloudflare trace，CONNECT 200、HTTPS 200，响应含出口 IP。16 个每分钟观察点全部为 running/healthy，两个端点都为 200。CPU 范围 0.28%–12.40%，RSS 范围 89.7–167.8 MiB。启动日志中的 panic、OOM、SQLite 锁和丢弃计数均为 0。
- 配置和状态命令为 scripts/deploy-resin.sh config -q 与 scripts/deploy-resin.sh ps。本次发布证据原存于下述备份目录，已于 2026-12-26 按用户要求清理。
- 回滚需同时处理数据库版本，不能只切换镜像。部署时复核 8 个平台的 egress_filter_json 均为空，egress_intel 与预算表均为 0 行。若回滚，先停止 Resin 并重新检查、备份当前数据库，再执行 state 000009 与 cache 000004 down migrations；确认 quick_check 通过且版本为 state 8/cache 3、dirty=0 后再恢复旧镜像。
- 2026-12-26 按用户要求删除本次部署的 SQLite/配置备份目录、服务器上传临时目录和本地镜像打包目录，并移除本轮添加的回滚镜像标签。部署前已存在的 resin:perf-20261210-final 标签及历史备份目录保留。

## 2026-12-26 本机出站拨号闸门与本地资源耗尽保护

- 仅本机 `resin` 服务；入口沿用 `docker compose --env-file .env`，Compose 项目/服务均为 `resin`，主配置和本机 override、三个外部卷、9200 端口均未修改。构建/发布命令为 `docker compose --env-file .env build resin` 和 `docker compose --env-file .env up -d --no-deps --force-recreate --timeout 75 resin`。
- 运行镜像 `sha256:d80b6e9f4a350fbbf56d3c90aef53499d6fa2c15880a85b1563d1f1625802650`（`resin-resin:latest`），当前容器 `0fcee117c514d312b18dd0fe11ea5a9e32c5744d1c128dbb564f2486d3621a3e`；源码基线 `085a029` 加本轮改动。历史旧镜像与备份在验证通过后按用户要求清理，仅保留当前运行镜像。
- 默认出站闸门：`RESIN_OUTBOUND_DIAL_RATE=40`、`RESIN_OUTBOUND_DIAL_BURST=80`、`RESIN_OUTBOUND_DIAL_CONCURRENCY=64`、`RESIN_OUTBOUND_DIAL_WAIT_TIMEOUT=2s`。闸门挂在 `DialWithSetup`，覆盖 CONNECT/SOCKS5、正向/反向 HTTP 新拨号、探测、出口验证和中转候选；中转候选的后续重试额外消耗速率令牌，已建立的长连接在拨号返回后立即释放名额。
- 本地资源耗尽（包括拨号闸门繁忙）统一返回 HTTP 503 `X-Resin-Error: LOCAL_RESOURCE_EXHAUSTED` 与 `Retry-After: 2`，SOCKS5 返回 network unreachable；不记录节点故障、不删除租约、不触发故障切换或中转候选重试。
- 验收：`go test ./... -count=1 -timeout=180s` 通过 1525 项，`go vet ./...` 通过，Windows amd64 交叉编译通过；容器 running/healthy，restart=0，OOM=false，`/healthz=200`，`/readyz=503` 仍为既有 `healthy_node_ratio_below_threshold`。30 个不同 UUID 并发真实 HTTPS CONNECT 24/30 成功，其余为上游超时/SSL EOF/502/504，无 `LOCAL_RESOURCE_EXHAUSTED`、panic、fatal 或 SQLite 锁错误。
- 端口耗尽专项压测：两轮各 100 个不同 UUID 并发 HTTPS CONNECT，成功数为 71/100、50/100，失败均为上游超时或 SSL EOF；压测期间新增 Windows 4231/4227 事件 0，Windows 动态端口峰值 1,527 个本地端点、唯一端口峰值 1,154，容器重启 0、OOM 0、unhealthy 0；冷却后唯一动态端口回落至 985。动态端口范围为 49152–65535 共 16,384。
- 清理：确认验证通过后，按用户要求删除本机全部 28 个历史 Resin 镜像标签、`.codex-artifacts`、`.local` 交易/恢复备份和 14 个 `E:/temp_agent_dir/resin-*` 备份目录，仅保留运行镜像 `resin-resin:latest`（`d80b6e9f4a35`）和当前源码。`E:/temp_agent_dir/resin-fix-20261223-1248` 与 `E:/temp_agent_dir/resin-reliability-20261222-1904` 因包含隐藏 `.git` 或只读模块缓存文件，普通删除被 Windows 拒绝，当前保留并待进一步授权强制清理。本文其余历史回滚标签和备份路径不再可用。
- 30/100 并发样本只覆盖短时高并发，未证明极端满载、持续故障节点或 Windows 宿主机动态端口长期趋势。

## 2026-12-26 US 部署 c347293

- 源码提交 c3472939412e63849f2e6530fbbb922126a416c5，Linux amd64 镜像 sha256:e744d7f398988f2ee46b6079ae211328054494c6ab546c8caa84d866416dbb14（resin:dev-c347293-amd64），归档 SHA-256 3d10feabd81a0f72f60b1f1be93d44c3e5564857f862e5327d829d1e89c63790；`/api/v1/system/info` 确认 version=dev-c347293-amd64、git_commit=c347293。
- US 服务器 Compose 项目 resin、服务 resin、端口 9200、原三个卷、.env 内容未变；仅重建 resin，其他容器 ID 未变化。Compose 主文件新增 `RESIN_OUTBOUND_DIAL_RATE/BURST/CONCURRENCY/WAIT_TIMEOUT` 默认值 40/80/64/2s 并注入容器；target-egress overlay 镜像切换为 resin:dev-c347293-amd64。
- 发布前在线备份 state/cache/metrics/request_logs 共 4 份 SQLite，quick_check 全部通过；state/cache 结构仍为 9/4，无迁移。
- 验收：healthz=200、readyz=200、容器 running/healthy、restart=0、OOM=false；经 9200 代理 6 个不同账号请求 Cloudflare trace，CONNECT=200、HTTPS=200 6/6；日志无 panic/fatal/OOM/SQLite 锁/LOCAL_RESOURCE_EXHAUSTED。
- 验证通过后按用户要求删除 US 服务器全部 Resin 备份（backups/、incoming/、旧镜像归档、compose .bak、.last_deploy_backup、/tmp/resin-*）及旧镜像标签 dev-6de32cff-amd64、dev-d8136854-amd64、perf-20261210-final，仅保留运行镜像 resin:dev-c347293-amd64；删除本机临时打包目录、历史备份目录 resin-fix-20261223-1248 与 resin-reliability-20261222-1904 及本机构建标签；本机运行镜像 resin-resin:latest 未动。

## 2026-12-26 US2 部署 c347293

- 源码提交 c3472939412e63849f2e6530fbbb922126a416c5，Linux amd64 镜像 sha256:7d27d286beb7938aba8be4d90a1ef30c97030fb5c3011b948e6bc4012ba11d4c（resin:dev-c347293-amd64），归档 SHA-256 7c36aeafcf73bed768f406f1d4f5f35a1ad096716dfcfb79708edb52dcc94ec2；`/api/v1/system/info` 确认 version=dev-c347293-amd64、git_commit=c347293。
- US2 服务器 Compose 项目 resin、服务 resin、端口 172.17.0.1:9200、原三个卷、cpus 0.5 与内存 768/896 MiB、.env 内容均未变；仅重建 resin，其他容器 ID 未变化。主 Compose 与 target-egress overlay 镜像均切换为 resin:dev-c347293-amd64；overlay 显式加入 `RESIN_OUTBOUND_DIAL_RATE/BURST/CONCURRENCY/WAIT_TIMEOUT` 为 40/80/64/2s。
- 发布前在线备份 state/cache/metrics/request_logs 共 4 份 SQLite，quick_check 全部通过。启动自动迁移 state 8→9（新增 platforms.egress_filter_json，默认 '{}'，8 个平台均为空条件）与 cache 3→4（新建 egress_intel、egress_intel_budget，0 行）；迁移后两库 quick_check 通过。
- 验收：healthz=200、readyz=200、容器 running/healthy、restart=0、OOM=false；经 172.17.0.1:9200 使用 6 个不同账号请求 Cloudflare trace，CONNECT=200、HTTPS=200 6/6；等待 60 秒后状态不变，日志无 panic/fatal/OOM/SQLite 锁/LOCAL_RESOURCE_EXHAUSTED。
- 验证通过后按用户要求删除 US2 全部 Resin 备份与无用文件（backups/ 全部历史与本次备份、incoming/、旧镜像标签 perf-20261210-final、dev-6de32cff-amd64 与 resin-local-rollback:resin-resource-optimization-us2-predeploy-20261210、/tmp/resin-* 临时文件），仅保留运行镜像 resin:dev-c347293-amd64；同时删除本机临时打包目录与本机构建标签，本机运行镜像 resin-resin:latest 未动。回滚现在需要从旧提交重新构建镜像并手工执行 state 000009 与 cache 000004 down migrations。
## 2026-12-29 WireGuard 关闭接收协程竞态修复发布

- 代码提交 `0e266725272503262198a68b94e672572aea4025`（`fix: 修复 WireGuard 关闭时接收协程竞态`），已推送 `origin/dev`。发布范围为本地 Docker、US2、US 的 Resin 服务。
- 本地 Compose 项目/服务为 `resin`，配置为 `docker-compose.yml` 与 `docker-compose.override.yml`，9200 端口和三个 `resin_restore_*` 卷仍挂载。当前容器 `20ccea5a71df63e6332c1d2e7dcf9cdd6cbade5815db18f3c6e0a250bd15ccbd`，镜像 `sha256:ceb6769d85843df661f4300140f7f65730db1ee636e813605345a37046e6b7d1`，running/healthy，restart=0，OOM=false。续核时 `/healthz=200`、全局 `/readyz=200`（healthy node ratio 12.27%，healthy egress IP ratio 88.87%）；system info 因未提供认证返回 401，未据此判断版本。
- US、US2 已按 US2 → US 顺序发布该提交。两台均完成 6/6 个不同账号的真实代理请求，CONNECT 成功且出口 IP 与租约匹配。US `/healthz=200`、Default 平台 `/readyz=200`；全局 `/readyz=503`，原因为健康节点及出口比例低于当时阈值。US 容器 ID `c65ba4dc642e`，镜像 `sha256:ceb6769d85843df661f4300140f7f65730db1ee636e813605345a37046e6b7d1`，restart=0、OOM=false。部署前 Compose、overlay、发布脚本 SHA-256 分别为 `e705bb684ee4ace111ff699236148afa7480b6be8799ba6b042f4916a5674816`、`cb7d4fc4374659a69b833608e4326f8a67e14770bc096c0d3ccf32f48790d8d6`、`6bedebf8a3fee5514b289cb4cafd9877bc414bc6d12e2c021816f60d6343a098`。
- US 发布前备份保留于 `/opt/docker_projects/Resin/backups/20261229T093521Z/wireguard-close/`，未删除。继续工作时本机到 ssh-manager 的远程执行工具不可用，系统 OpenSSH 也无法解析 ssh-manager 专用主机别名，因此未能复核该目录权限、文件 SHA-256 和 SQLite `quick_check`，也未能再次核对 US/US2 当前容器及其他容器身份。上述远端发布状态与真实请求结果来自本轮之前已取得的证据，不代表本次续核完成。
- 本地续核时 6 次真实代理样本历史记录为 CONNECT 4/6、出口匹配租约 2/6；不与 US/US2 的 6/6 样本合并统计。当前本地 `/readyz=200` 与 US 发布时的全局 503 是不同实例和观测时点。
- 配置检查入口为 `scripts/deploy-resin.sh config -q`，状态查询入口为 `scripts/deploy-resin.sh ps`。本次只发布应用镜像，没有主动修改持久配置或数据库结构。US 回滚镜像和本次数据库备份均保留；回滚前先停止 Resin、复核并备份当前数据库，再恢复原镜像及对应部署参数。

## 2026-12-29 P0 拨号恢复与 WireGuard 资源优化发布

- 源码提交 `1771211bb5e43009110ca04161e23a1ee6eec9eb`（`fix: 修复出站拨号闸门与探测熔断并优化 WireGuard 资源`），已推送 `origin/dev`。US2、US 按此顺序发布，使用固定标签 `resin:dev-1771211-amd64`，实际镜像均为 `sha256:4e79ef962c580494a533312803a70ba73297506ec79e3adeba9185f9793ef83b`；认证后的 system info 回读 `version=dev-1771211` 和完整源码提交。
- 两台继续使用 `/opt/docker_projects/Resin/scripts/deploy-resin.sh`，项目和服务均为 `resin`，依次加载 `docker-compose.yml`、`docker-compose.target-egress.yml` 及原 `.env`；配置检查为 `scripts/deploy-resin.sh config -q`，状态查询为 `scripts/deploy-resin.sh ps`，重新发布为 `scripts/deploy-resin.sh up -d --no-deps --no-build --force-recreate resin`。保留原三个卷 `resin_resin_cache`、`resin_resin_state`、`resin_resin_log` 和 9200 端口，US2 仍绑定 `172.17.0.1:9200`，US 保留原绑定；本次没有数据库结构迁移。原会话记录发布时仅 Resin 容器变化，其他容器身份未变。
- P0 实现后台拨号独立配额、本地资源错误不惩罚节点及延迟重试、超时拨号的有界回收与诊断指标，并修复 Hysteria/Hysteria2/TUIC 初始拨号和握手的 context。WireGuard 默认 batch 为 16、worker 为 2、缓存上限为 32。两台运行配置回读为 dial rate/burst/concurrency/background/wait `40/80/64/16/2s`、WireGuard 缓存 `32`。
- 原会话已完成默认全量 1531 项、五标签定向 295 项、QUIC context 回归 4 项及 `go vet ./...`；本地 Docker 已重建验证。原会话发布验收 US、US2 各 6/6 次真实 HTTPS CONNECT 成功，出口均与租约一致。本次仅补部署与清理记录，没有修改程序源码或重复运行源码测试。
- 续接复核（北京时间 21:55 至 22:00）：US2 容器 `b58c31154ddd`、US 容器 `9d554dfd49d1` 均 running/healthy、restart=0、OOM=false；healthz、全局 readyz、使用实际 `platform_id` 的 Default readyz 均为 200，Compose 配置检查通过。采样内存 US2 `190.9 MiB`、US `199.5 MiB`，CPU 分别 `0.88%`、`1.67%`；两台拨号闸门当前 orphaned=0、waiting=0、busy_total=0。自本次启动以来 panic/fatal/OOM/SQLite locked/LOCAL_RESOURCE_EXHAUSTED 日志计数均为 0。
- 本次独立真实补验：US HTTPS CONNECT `2/2`、出口匹配 `2/2`；US2 HTTPS CONNECT `2/2`、出口匹配 `1/2`。US2 复现此前已知的 P1 出口记录一致性问题，不能将 P0 发布完成解释为该问题已解决；两批样本分别保留，不以原会话 6/6 覆盖本次错配。尚未完成 24 至 48 小时稳定性验收，既有非 lite gRPC/multiplex 残余路径未在本批修改。
- 清理：原会话已删除两台 Resin 的全部历史及本次 `backups/` 内容、`incoming/` 镜像归档和旧 Resin 镜像标签；本次确认两个目录均为空、Resin 镜像仅保留当前固定标签。另核对并逐台删除 `/tmp/resin-0e266725-linux-amd64.tar`（各 `28,953,088` 字节），均为无打开文件描述符、无容器挂载引用的旧镜像归档，独立读取确认已移除。本节替代此前远端备份和旧镜像仍保留的描述；原数据卷继续保留。现在回退程序需要从旧提交重新构建或加载镜像并调整 Compose 镜像引用，已删除的历史数据库备份不能用于恢复。

## 本机构建与连接诊断

本机 Compose 的 Resin 服务使用 `json-file`，单个文件轮转阈值为 20 MiB，最多保留 3 个文件。变更日志选项需重建容器。数据库请求明细沿用原保留策略。路由决策和切换明细共享决策编号，记录前 4 个及此后每 64 个中的 1 个。出口熔断的打开、重置、到期分别按同一比例采样。统计使用管理接口 `GET /api/v1/metrics/snapshots/node-pool` 的累计计数，采样日志仅用于排查个例。

看板的 `routed_connect` 统计本次进程启动以来已经结束、进入平台路由的 HTTP CONNECT，排除直连绕过、普通 HTTP 和 SOCKS5。首拨和次拨以对应实际拨号次数为分母，成功要求完成必要的协议握手。最终拨号成功率为首拨成功加次拨成功除以首拨次数。故障切换成功率为次拨成功除以触发切换次数，找不到可用备选也计入分母。双向正常传输和建连取消均以全部结束请求为分母。CONNECT 200 之后发生单向、无回包、客户端中断或策略关闭，均不计为双向正常。隧道内业务结果需另验。响应前取消在新请求日志中记为 `client_cancel` 和 `net_ok=false`，不处罚节点，历史数据保留原口径。

目标取小写主域（eTLD+1）或 IP 的 SHA-256 前 12 个十六进制字符。前 128 个目标单列，其余计入 `other`。当前已验证独立出口按健康、已启用节点去重，要求地址和出站实例仍与有效期内的稳定样本匹配，具体平台还可能有额外过滤条件。

本机镜像构建可显式传入 `VERSION`、`GIT_COMMIT` 和 `BUILD_TIME`。在干净的 PowerShell 工作区可用以下命令构建，构建后按原 Compose 项目和覆盖文件重建单个服务，并核对 `GET /api/v1/system/info`。

```powershell
$revision = git rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw 'Cannot resolve HEAD' }
$changes = git status --porcelain
if ($LASTEXITCODE -ne 0 -or $changes) { throw 'A clean working tree is required to label the image with HEAD' }
$stamp = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ')
docker compose build --build-arg "GIT_COMMIT=$revision" --build-arg "BUILD_TIME=$stamp" resin
```

省略提交号时，Dockerfile 自动生成 `source-<sha256>`，涵盖 Go 模块文件、后端源码目录、第三方源码和嵌入的前端产物。该值只标识这些输入，不能用于 Git 检出。省略时间时采用编译层执行时的 UTC 时间，命中缓存可能复用该时间。

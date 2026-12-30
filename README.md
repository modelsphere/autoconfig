# autoconfig

**让路由层的后端列表跟着 Kubernetes 自动收敛的 operator。**

在 k8s 上跑推理服务时,后端 pod 的 IP 会随扩缩容、重启、滚动更新不断变化。而前面的路由组件
—— openresty、cache-aware-router(CART)、监控 —— 各自维护着一份 peer / worker / 采集目标列表。
人工同步这几份列表既繁琐又容易漏:扩容了没加进去等于白扩,缩容了没摘掉就是持续打死 IP。

autoconfig 用一个 `ModelRoute` 自定义资源描述「一个模型的路由长什么样」,然后:

1. **发现** —— watch 该模型对应 Service 的 EndpointSlice(或 pod label),得到当前就绪的后端端点;
2. **渲染** —— 生成 openresty 的路由配置、CART 的 workers 列表、监控的采集行;
3. **下发** —— 写进各消费方已有的 ConfigMap,由它们各自的 sidecar 热重载生效。

```bash
kubectl apply -f config/samples/modelroute-glm.yaml
kubectl get mr -A      # NAME  BACKENDS  CART  READY  AGE
```

后端扩缩容时不需要任何人工操作,`BACKENDS` 列会自己变。

## 它不做什么

- **不创建 chart、不创建 ConfigMap** —— 只把内容写进消费方**已有**的 ConfigMap。消费方的部署、
  初始配置、sidecar 挂载由各自的 chart 负责(见「消费方接入」)。
- **不代理流量** —— 它是控制面,数据面仍是 openresty / CART。
- **不管非 LLM 之外的健康语义** —— `modelType: video` 走纯反向代理,不套 token 级限流那一套。

## 快速上手

```bash
# 1. 部署 controller(chart 含 CRD + RBAC + Deployment;chart 在 modelsphere/helm-charts)
helm repo add modelsphere https://modelsphere.github.io/helm-charts
helm upgrade --install autoconfig modelsphere/autoconfig -n llm-route --create-namespace

# 2. 声明一条路由
kubectl apply -f config/samples/modelroute-glm.yaml

# 3. 看发现结果
kubectl get mr -A
kubectl describe mr <name>     # status 里有 backends / cartPeers / conditions
```

不用 helm 时走 kustomize(同源生成物):`make install`(装 CRD)+ `make deploy`(起 controller)。

**⚠️ 卸载顺序:先删 ModelRoute,再 `helm uninstall`。** ModelRoute 带 finalizer
(`routing.modelsphere.dev/cleanup`),要 controller 在跑才能摘。若先 uninstall(删了 controller)
再删 ModelRoute / namespace,ModelRoute 会卡住、拖住 namespace 与 CRD 的删除。
正确顺序:`kubectl delete mr --all -A` → `helm uninstall`。
(chart 里用 `modelRoutes` 声明的 ModelRoute 由 helm 托管,uninstall 前会随 release 删除、
controller 还在 → 自动摘 finalizer,无此问题。)
已卡住的补救:`kubectl patch mr <n> -n <ns> --type=merge -p '{"metadata":{"finalizers":[]}}'`。

## 工作原理

![autoconfig 架构:controller 按 Service 发现后端端点 → 写 openresty / CART / monitor 三个 ConfigMap;openresty/CART 里 reload sidecar 收 SIGHUP 热重载,monitor 自身每 60s 热加载](docs/architecture.png)

三个独立二进制 / 镜像,各司其职:

| 组件 | 镜像 | 角色 |
|---|---|---|
| **controller** | `autoconfig`(`cmd/`) | 唯一发现逻辑 + RBAC 一处;watch ModelRoute + EndpointSlice + Pod → 发现 → 渲染 → 写 ConfigMap + status。controller 自身 `replicas>1` 时靠 manager 的 leader 选举保证只有一个在干活。 |
| **reload sidecar** | `autoconfig-reload`(`cmd/reload`) | 跑在消费方 pod 里,watch 挂载的 ConfigMap 文件,变化就 `kill -HUP` 主进程(靠 `shareProcessNamespace`)。CART / openresty 收 SIGHUP 优雅重载。 |
| **hagate sidecar** | `autoconfig-hagate`(`cmd/hagate`) | 消费方 **master-standby**:2 副本都保持 Ready,但只有持 Lease 的 leader 给自己 pod 打 `<name>-active=true` 标签;Service selector 带这个标签 → **只有 leader 进 endpoints**。用标签而非 readiness 门控,standby 不会永久 NotReady 卡住滚动。 |

三个镜像的 tag 与 chart 版本同线(chart 的 `appVersion` = 镜像 tag),见「构建」。

## 两个 sidecar 的实现原理

消费方 pod(openresty / CART)里除主容器外各挂两个 autoconfig sidecar:**hagate**(主备门控)+ **reload**(配置热重载)。
两者都靠 `shareProcessNamespace: true` 与主容器同 pod 协作。

### hagate —— master-standby 单活门控

**为什么要单活**:openresty / CART 是**有状态**路由器(openresty 有 session 亲和 + `active_conns` 并发计数,
CART 有 prefix-cache radix tree)。多副本同时进 Service endpoints = 缓存被打散、并发计数分裂,路由质量下降。
所以要 **2 副本主备(master-standby)**:都保持运行,但同一时刻只有一个对外收流量。

**为什么不用 readinessProbe 门控**:若让 standby 的 readiness 恒 NotReady 来挡流量,Deployment 滚动时
`maxUnavailable`/`minReady` 会把「永久 NotReady 的 standby」当成不可用 → 滚动卡死。故改用**标签门控**而非 readiness。

**机制**:每 pod 一个 hagate sidecar 参与 Lease `<name>-ha` 的 leader 选举。
- 只有持 Lease 的 leader 给**自己 pod** 打 `<name>-active=true` 标签;
- Service 的 selector 带这个标签 → **只有 leader 的 pod 进 endpoints**,standby 在池外待命;
- 消费方上游(如 openresty 的 cart 层)走 **Service ClusterIP VIP**,VIP 恒指 active leader → failover/rollout 对上游透明。

**level-triggered 自愈**:每 2s 读 pod 实际标签,与「**该不该 active**(= 是 leader **且**本地 app 端口可连)」比对,
不符就纠正 —— 标签被外部误删也能自愈;本地 app 端口连不上时即便是 leader 也主动摘标签(避免把流量导向坏 pod)。

**failover**:计划内下线(SIGTERM=删 pod/滚动/驱逐)release Lease → standby ~1-2s 接管**新**流量;
本 pod **保留** active 标签作 **terminating endpoint**(deletionTimestamp),靠 CNI 的 graceful-terminating
把新连接导向 standby、老在途连接留在本 pod 排空(配合主容器优雅停 + grace),**不硬摘标签 → 不 reset 在途连接**,
pod 退出即自动出 endpoints。存活丢主(Lease 续约失败但 pod 没死)才摘标签离开 Service(避免 2-active)。
硬崩则等 Lease TTL 过期后接管。

**监控组件不做 HA**:采集/告警是**自主轮询循环**(不接收外部流量),readiness 门控挡不住重复采集,
单活无意义 → 单例(`replicas: 1` + `Recreate`),chart 不带 hagate。
openresty/cart 默认开(`replicas: 2` + `ha.enabled: true`)。

### reload —— 配置热重载

**问题**:autoconfig 改写了 ConfigMap,主进程(nginx / CART)要重读配置才生效,但不能重启(会断在途长流式连接)。

**机制**:每消费方 pod 一个 reload sidecar:
- 把输出 ConfigMap **整卷挂**(非 subPath —— subPath 不随 ConfigMap 更新同步)到 `--watch` 目录,用 fsnotify 监听;
- 文件变 → 找主进程 pid(读 `/proc/*/cmdline` 匹配 `nginx: master` / `cache-aware-router`;
  **用 cmdline 不用 `comm`** —— comm 截断 15 字符、且要避开 nginx worker)→ `kill -HUP`;
- nginx / CART 收 **SIGHUP 都是优雅重载**:坏配置只 log warning + 保留旧配置,绝不中断在途请求。

**传播延迟**:kubelet 同步挂载的 ConfigMap 有 ~1min 延迟(AtomicWriter `..data` 原子软链切换 →
reload 看到的永远是完整文件,不会读到半写)。

**openresty 侧 `--sock-dir`**:per-model server 监听 unix socket,模型删除后 nginx 不会自动 unlink
残留 `.sock`;reload 前先删掉「已无 conf 引用」的孤儿 socket。

## ModelRoute CRD

`ModelRoute`(`routing.modelsphere.dev/v1alpha1`),一个模型一个对象,`kubectl apply` 当场 CEL 校验、
`kubectl get mr` 看发现结果。完整样例见 [`config/samples/modelroute-glm.yaml`](config/samples/modelroute-glm.yaml)。
下表逐字段说明(✅=必填)。

**`spec` 顶层**

| 字段 | 必填 | 含义 |
|---|---|---|
| `modelType` | 可选 | 这条路由服务的是哪类模型,决定渲染方式。默认 `llm`;`video` = 视频生成,见下 |
| `discovery` | ✅ | 本模型的后端桶发现方式(喂 CART workers / nginx backend / monitor services) |
| `cart` | 可选 | 配了 = autoconfig 管这个 CART;省略 = nginx 直连后端(无 CART 层) |
| `nginx` | ✅ | openresty 路由:渲染 peers → `session_route_<route>.conf` |
| `monitor` | 可选 | 把发现的后端/入口/CART 也写进共享的监控配置 |

### modelType:一条路由服务哪类模型

| 取值 | 渲染成什么 | 适用 |
|---|---|---|
| `llm`(默认) | 走 lua 路由引擎:会话亲和、TTFT/TPS 限流、自适应并发、CART 前置 | `/v1/chat/completions` 这类 token 流式接口 |
| `video` | **纯反向代理**:不解析请求体、不限流;放开超时、关响应缓冲、透传 `Range`、补齐 `X-Forwarded-Host/Proto` | 视频生成:异步建任务 + 轮询 + 大文件下载 |

为什么视频不能套 LLM 那套:请求体可能是 64MB 的 base64 图(引擎要解析 body 取 model)、
一条片子要 1~3 分钟才出结果(TTFT/TPS 这类 token 级指标无从谈起)、响应是几十 MB 的视频流
(响应缓冲会把它憋在内存或磁盘上),而下载接口还要支持断点续传(`Range` 必须原样透传)。

`video` 的可用调优项如下(其余会被 CEL 拒,避免「配了以为生效」):

| `nginx.values` 键 | 默认 | 含义 |
|---|---|---|
| `max_body_size` | `64m` | 请求体上限(I2V 允许 base64 传图) |
| `proxy_timeout` | `3600s` | 读/写超时(生成 + 大文件下载) |
| `connect_timeout` | `10s` | 连后端超时 |
| `rate_limit` | **不配 = 不限速** | **单连接**下载限速,配了才渲染 `limit_rate`。接受 `200Mbps`/`1.5Gbps`(比特口径,自动换算成 nginx 要的字节/秒)或 nginx 原生写法(`25m`/`512k`) |
| `rate_limit_after` | `1m`(仅当配了 `rate_limit`) | 前 N 字节全速。建任务/查询/删除都是几百字节的 JSON,不该被下载限速拖慢 |
| `upload_conn_limit` | 不配 = 不限 | 每 IP 同时在传的连接数(`limit_conn`),超出直接 503 |
| `upload_req_limit` | 不配 = 不限 | 每 IP 请求速率(`limit_req`,nginx 原生写法如 `10r/s`) |
| `upload_req_burst` | 不配 = 无突发 | 配合 `upload_req_limit` 的突发额度 |
| `api_keys` | 不配 = **不鉴权** | 逗号分隔的 Bearer token,与 LLM 路由同一套约定;不匹配返回 401 |
| `auth_public_paths` | `~^/v2/video_generation/[^/]+/content$` | 免鉴权的路径(nginx map 左值)。默认放行下载:`content.url` 交给最终用户,浏览器不带 Authorization 头,而任务 id 是 UUID、相当于一次性能力 URL。置空 = 连下载也要 key |
| `upload_limit_key` | `$http_x_real_ip` | 上面两个 zone 按什么分组。**不能用 `$binary_remote_addr`**,原因见文末 |

**下载限速必须配合开缓冲**:`proxy_buffering off` 时 `limit_rate` 会被 nginx 完全忽略
(50MB 实测:静态文件 4.99s / 开缓冲 4.61s / 关缓冲 0.089s,`proxy_limit_rate` 同理)。
所以配了 `rate_limit` 时模板渲染成 `proxy_buffering on` + `proxy_max_temp_file_size 0`
—— 开缓冲但不落临时文件,缓冲区满即对上游反压;不配限速时仍是 `proxy_buffering off` 边收边发。

**上传方向没有字节级限速**:`limit_rate`/`proxy_limit_rate` 都只作用于响应,nginx 没有
限制请求体读取速率的指令(真要做只能在 lua 里自己读 `ngx.req.socket` 加 sleep,会丢掉
`proxy_request_buffering` 的现成反压)。所以上传靠三道闸:`max_body_size` 卡单条体积、
`upload_conn_limit` 卡并发、`upload_req_limit` 卡频率 —— 单个来源的入向带宽 ≈ 并发数 × 单条速率。

限速只限**速度不限大小** —— `client_max_body_size` 管的是请求体,和响应无关;
`proxy_buffering off` 也让响应不落临时文件,所以下载的视频多大都行(1GB 按 200Mbps 约 40 秒)。
`proxy_read_timeout` 限的是两次数据之间的间隔,不是总时长。

CEL 还会拒掉 `video` + `cart` / `slo` / `monitor`:前两个是 LLM 专用;监控的探活与告警
按 LLM 端点设计,指向视频服务只会产生假告警(用 Prometheus 抓服务自己的指标)。

peers 的优先级在 `video` 下映射成 nginx 的主用/`backup` 两档:优先级最高的一组主用,
更低的(如 `backend-svc` 这种 VIP 静态兜底)标 `backup`,pod-IP 那层全挂了才顶上。

**下发通道与 llm 完全一致**:同样写进 `nginx.outputConfigMap` 的 `session_route_<route>.conf` 键,
同样由 reload sidecar 监听挂载目录 → `SIGHUP` 生效,没有第二条通道。
(sidecar 还靠 conf 里的 `listen unix:.../<route>.sock;` 判断哪些 socket 仍在用,
video 模板保持同样的 listen 行格式,有用例守着。)

样例见 [`config/samples/modelroute-minimax-h3.yaml`](config/samples/modelroute-minimax-h3.yaml)。

**`spec.discovery`** —— 一桶后端怎么发现

| 字段 | 类型 | 默认/约束 | 含义与配置 |
|---|---|---|---|
| `service` | string | 与 `selector` **二选一** | EndpointSlice 发现(推荐);支持 `ns/name` 跨 ns(裸名默认同 ModelRoute 的 ns)→ ModelRoute 可放中心 ns |
| `selector` | string | 与 `service` **二选一** | pod label 发现(没建 Service 的单机/单卡兜底) |
| `port` | int | 可选,省略自动推导 | 后端端口;service 路径从 EndpointSlice 取、selector 路径从 containerPort 取(仅单端口可推) |
| `includeNotReady` | bool | `false` | 默认只取 Ready 端点(排空中端点自动排除);`true` = 含未 Ready |

**`spec.cart`** —— 省略整段 = 无 CART

| 字段 | 类型 | 默认/约束 | 含义与配置 |
|---|---|---|---|
| `service` / `selector` | string | **二选一** | CART pod 发现(供 openresty 的 cart source);`service` 支持 `ns/name` |
| `port` | int | 省略推导 | CART 端口(EndpointSlice/containerPort 单端口自动推) |
| `outputConfigMap` | string | ✅ | 写 CART `config.yaml` 的目标 `ns/name`;底稿(server/cache/health)由 CART chart 的 `values.baseConfig` 建在此 CM,autoconfig 只重填 `workers` 段 |
| `maxLoad` | int | `20` | 每 worker 的 `max_load` |

**`spec.nginx`** —— openresty 路由

| 字段 | 类型 | 默认/约束 | 含义与配置 |
|---|---|---|---|
| `route` | string | 省略 = `metadata.name` | 路由短名 = conf 文件名 + openresty dict 名 + `<route>.sock` + 外部路径 key `/<route>/`。**字符集必须 ⊆ `[a-z0-9._-]`**(做 dispatch 路径捕获正则;含大写会派生不到 socket → 8080 打不通) |
| `peers` | list | ✅(≥1) | 有序 peer 组(见 `peers[]` 表) |
| `outputConfigMap` | string | ✅ | 输出 ConfigMap `ns/name`(多路由共享,每路由一个 key,finalizer 摘各自 key) |
| `values` | map | 可选 | 任意调优项原样渲染进 lua `register_route` 返回表(key=value)→ 加新调优项无需改代码 |
| `service` | string | 可选 | nginx 入口自身的 Service `ns/name` → 供监控的 `nginx:` 行 + 入口 pod 扩缩事件驱动;端口取 Service 的 dispatch 命名端口 8080 |
| `selector` | string | 可选 | nginx 入口 pod label 发现(没建 Service 兜底;与 `service` 二选一,都配则 `service` 优先) |

**`spec.nginx.values` 示例 —— 开启动态限流(自适应并发 AIMD)**

配了 `tps_limit_tps` 即对本路由 opt-in;未显式 `adaptive_cc: "false"` 时,`adaptive_cc` 按全局默认自动开。
删掉 `values` 即退回不限流。

```yaml
spec:
  nginx:
    route: qwen
    service: llm-route/openresty
    outputConfigMap: llm-route/openresty-conf
    values:                       # 任意 key 原样渲染进 lua register_route opts(值必须字符串)
      tps_limit_tps: "30"         # 解码速率下限(tok/s):EWMA 低于它→AIMD 缩并发,高于它→涨(= opt-in 闸门)
      # adaptive_cc_min: "10"     # 可选:并发下限(不配 = 静态 max × 全局 min_frac 派生)
      # max_body_size: "50m"      # optional: this route's request body limit (nginx size; default 10m from the
      #                           # openresty image, dispatch 100m is the ceiling; behind CART raise CART's too).
      #                           # Needs an openresty image that no longer sets it in router_locations.inc --
      #                           # on an older one nginx -t fails on the duplicate and no route reloads.
      # ttft_limit_ms: "60000"    # 可选:TTFT 软控阈值
      # adaptive_cc: "false"      # 可选:显式关自适应,走静态硬熔断
    peers:
    - { use: cart, priority: 3, maxConcurrencyFromBackend: true }
    - { use: backend, priority: 2, maxConcurrency: 100 }
    - { use: backend-svc, priority: 1 }
```

生效后 openresty 侧 `GET /<route>/_tps_status` 应见 `opt_in=true, adaptive_cc_on=true`。

**`spec.nginx.peers[]`** —— 有序分层(数字大=优先,高优层全 banned 才级联到低层)

| 字段 | 类型 | 默认/约束 | 含义与配置 |
|---|---|---|---|
| `use` | enum | ✅ `cart`\|`backend`\|`backend-svc` | 见下「三档 `use`」 |
| `priority` | int | — | openresty peer 优先级(建议 cart=3、backend=2、backend-svc=1) |
| `maxConcurrency` | int | omitted: `backend-svc` gets backend `maxConcurrency` × number of backends; other tiers use `values.default_max` | 该组所有 peer 的并发上限 |
| `maxConcurrencyFromBackend` | bool | 仅 `use:cart` 有意义 | `true` = cart 并发上限动态 = 后端单实例并发 × 后端数(CART 扇出到 N 后端,容量随扩缩自动变);设了则忽略静态 `maxConcurrency`,且**要求 `backend` 组 `maxConcurrency>0`** 作乘数 |
| `probePath` | string | 省略见右 | openresty 健康探测路径覆盖(GET,状态行含 200=健康否则 ban)。`use:cart` 默认 `/health`(CART 的 `/v1/models` 是缓存端点、worker 全挂也返 200,不能当信号);其余层默认空 = 用 route 的 `health_probe_path` |

三档 `use`:
- **`cart`**(priority 3)—— CART 上游,走 **CART Service 的 ClusterIP(VIP,非 pod IP)**:CART 是 master-standby,
  VIP 恒指 active leader → CART failover/rollout 对 openresty 透明,autoconfig 无需重写。
- **`backend`**(priority 2)—— 后端 **pod IP**(session 亲和 / least_conn / per-peer 健康的主力层)。
- **`backend-svc`**(priority 1,可选兜底)—— 后端 **Service 的 ClusterIP(VIP)静态兜底**:
  **autoconfig 本身宕 + 后端 rollout** 时 pod-IP 层是死 IP 又没人重写 → 若无兜底会全断;
  VIP 由 kube-proxy 维护、不依赖 autoconfig 存活,pod-IP 层全 banned 后级联到它 →
  **降级(走 kube-proxy、无亲和)但不全断**。需 `discovery.service`(selector 模式无 VIP,自动跳过)。
  Without its own `maxConcurrency` its cap is the backend tier's `maxConcurrency` × number of
  backends, the same capacity it fronts. Before, it fell back to openresty's `default_max` (20),
  so a failover to this tier capped the whole route at 20.

**`spec.monitor`** —— 可选;监控组件自身每 60s 热加载,**无 reload sidecar**(区别于 nginx/CART)。每模型一个 key,三类行:

| 字段 | 类型 | 默认/约束 | 含义与配置 |
|---|---|---|---|
| `outputConfigMap` | string | ✅ | 写监控配置的 ConfigMap `ns/name`(多模型共享,每模型一个 key) |
| `model` | string | 省略 = `metadata.name` | `service:` 行的 model 字段(served-model-name) |
| `gpuType` | string | 省略自动推导 | `service:` 行的 gpu_type;省略 = 从后端节点 GPU label `nvidia.com/gpu.product`(GFD)推短名,推不出留空 |
| `nginx` | bool | 默认 `true`(当 `spec.nginx` 配了 service/selector) | 复用 nginx 入口发现写 `nginx:` 行;`false` 关 |
| `router` | bool | 默认 `true`(当配了 `spec.cart`) | 复用 `spec.cart` 发现的 CART pod 写 `router:` 表(`.../workers`);`false` 关 |

三类输出行格式:`service: <name> \| <url> \| <model> \| <gpu_type>`(每后端实例一行)、
`nginx: <svc>-<i> \| http://ip:8080/<route>`、`router: <name>-router-<i> \| http://ip:port/workers`。

**CEL 校验(apply 时即报错)**:① `discovery`/`cart` 的 `service` 与 `selector` 必须**恰好一个**;
② `nginx.peers` 用了 `cart` 必须配 `spec.cart`;③ `cart` 用 `maxConcurrencyFromBackend` 必须给
`backend` 组配 `maxConcurrency>0`。

## ModelFleet CRD

**一个模型跑在多类算力上,对外只有一个模型名和一个地址。** `ModelRoute` 的粒度天生是
「一个模型 + 一桶同质后端」—— 一类硬件一条。`ModelFleet` 是它之上的聚合层:把若干条
`ModelRoute` 聚成一个对外模型,在**网关**上做统一入口与按权重/优先级分流。
openresty、CART、引擎都不动,swiss 的创建流程也不变。

```yaml
apiVersion: routing.modelsphere.dev/v1alpha1
kind: ModelFleet
metadata: {name: glm-5.3, namespace: llm-route}
spec:
  modelName: glm-5.3            # 客户端 body.model
  defaultMember: h100           # 可选,缺省 = 第一个非 disabled 的成员;没有成员可选时的落点
  gateway:
    namespace: higress-system   # WasmPlugin 所在 ns
    service: openresty:8080     # Ingress 的后端;成员靠【路径】区分
    externalURL: http://<gw>:31080        # 发布成 status.endpoint + /v1
    authConsumers: [ops]                  # key-auth 本路由的 allow 名单
    # upstreamAuthSecretRef 省略 = openresty-api-keys:keys(那把 key 本来就在那儿);
    # 只在要指向别的 Secret 时写,openresty 不要 key 时写 "none"
  members:                      # 成员【引用】ModelRoute,不重抄地址
  - name: h100                  # = 决策表 backend id = 网关指标标签,改名等于删了重建
    hardware: {vendor: nvidia, model: H100, replicas: 2}
    backend: {modelRouteRef: glm-53-h100}           # 路径前缀从 ModelRoute 的 nginx.route 读
  - name: ascend
    hardware: {vendor: huawei, model: 910B4, replicas: 1}
    backend: {modelRouteRef: glm-53-ascend}
  trafficPolicy:                # decision-gen 写这一段;整段省略 = 成员间平均分
    revision: 42                # 仅审计标签;收敛判定用 generation/observedGeneration
    members:                    # tier 小的优先;weight 同 tier 内相对值,0 = 摘掉
    - {name: h100,   tier: 0, weight: 8000}
    - {name: ascend, tier: 0, weight: 2000}
```

**三方写同一个对象,各占一棵互不相交的子树**,靠 Server-Side Apply + 各自的 fieldManager:

| 字段 | 写入方 | 读取方 |
|---|---|---|
| `modelName` / `gateway` / `defaultMember` / `members[]` | console | reconciler、decision-gen |
| `trafficPolicy` | decision-gen | reconciler、console(展示意图值) |
| `status.*` | 本 controller(status 子资源) | console、decision-gen |

⚠️ **必须 `kubectl apply --server-side --field-manager=<你自己的名字>`**。
client-side apply、helm upgrade、拿自己构造的整对象 `Update`,三种都会把对方的字段整段抹掉
且不报错(helm 把 CART 的 live 调优写回底稿就是这么丢的)。

**reconciler 在网关上改这四个对象**(每个 fleet 一条规则,绑在自己那条 Ingress 上):

| 网关对象 | 写什么 | 漏了会怎样 |
|---|---|---|
| `Ingress`(每 fleet 一条) | 匹配 model-router 写的 `x-higress-llm-model` 头;**不配 rewrite-path** | 路由不生效 / 所有成员被钉死在同一路径 |
| `ai-backend-router` | `trafficPolicy` → 决策表(backend id、path、tier、weight) | 没有后端表,无法分流 |
| `key-auth` | 本路由的 allow 名单(**key 不经本 CR**,consumer 定义仍在网关 chart);空名单 = `allow: []` = 403 | **路由变成开放的**(网关 `global_auth: false`,没有规则 = 插件不跑,不是 403) |
| `ai-proxy` | 网关给 openresty 的 key(从 Secret 读) | 401 |
| `ai-statistics` | 把本路由加进列表 | 没有 token 指标 |

**先写插件规则,最后建 Ingress**。Ingress 是「路由可达」的那一步,守它的东西必须先就位 ——
反过来写,插件中途失败就会留下一条**已经可达、但 key-auth 规则没写进去**的路由:不带 key 也返 200,
而现场只有 CR 上一个 `GatewaySynced=False`。规则里引用一条还不存在的 Ingress 是惰性的,所以这个顺序自己不开窗口。

**不填 `authConsumers` = 谁都不许调**,渲染成 `allow: []`,插件读作「nobody is allowed」回 403。
这和「不写规则」是两件不同的事,而不是同一件事的两种值:网关跑在 `global_auth: false` 下,
一条**没有 key-auth 规则**的路由不是被拒而是**开放的**(插件对它根本不跑)。所以漏填一个字段
绝不能成为公开路由的来路 —— 要公开就显式写 `authConsumers: ["*"]`,只有它不写规则。

**`authConsumers` 的名字在发布前对着 key-auth 的 `defaultConfig.consumers` 校验**。
名字写错插件不会报错,只会对所有调用方回 403,而 CR 显示同步正常 —— 以前这是网关 chart 在渲染时拦下的,
现在 allow 名单归我们写,校验也跟着搬过来。同理,`upstreamAuthSecretRef` 的值不能同时是某个 consumer 的
credential:那是网关递给 openresty 的凭证,一旦它也能当调用方凭证用,泄露一次等于开两道门。

**接新插件不用改 autoconfig**:`spec.gateway.extraPlugins` 是个 map,key 是 WasmPlugin 对象名,
value 原样下发成本路由的 matchRule。限流、上下文准入这类 autoconfig 没有任何需要理解的东西的插件,
走这条路 —— chart 部署一次插件(镜像/phase/priority/failStrategy 本来就是 chart 的事),
CRD 和 controller 零改动。

```yaml
gateway:
  extraPlugins:
    cluster-key-rate-limit:
      rule_name: glm-53
      limit_by_header: x-mse-consumer
      limit_keys: [{key: tenant-a, query_per_minute: 600}]
```

**哪些插件必须类型化、不能透传**:配置依赖「写入方看不见的东西」时 ——
`ai-backend-router` 的表是算出来的(路径来自 ModelRoute、权重按就绪成员归一,都是集群实时状态);
`ai-proxy` 的内容是密钥(透传等于把明文写进 CR);`key-auth` 的 allow 要对着网关的 consumers 交叉校验,
而且「谁能用这个模型」是 console 要当一等字段读写的策略。这三个写进 `extraPlugins` 会被 reconciler 拒掉
(`GatewaySynced=False`,什么都不写)。**这里没有 CEL 这一道**:API server 会把「value 带
`x-kubernetes-preserve-unknown-fields` 的 map」整个排除在 CEL 的类型系统之外,给这个字段写规则会让
整个 CRD 装不上去 —— 原样透传和 API server 侧校验,在同一个字段上只能要一个。`ai-statistics` 不在此列,
可以覆盖。

⚠️ **透传的内容不校验**。插件的校验在网关侧,写错了 apply 照样成功,要到网关加载插件时才炸,
而一个插件出问题会连带卡住所有插件的配置下发。用它就等同于直接写网关配置。

**插件不存在时的分寸**:有东西要写却写不进去,就是失败 —— `ai-backend-router` 缺了没有分流,
`key-auth` 缺了而 fleet 配了 `authConsumers` 就是**一条不鉴权的路由**,都置 `GatewaySynced=False`。
**本来就没东西要写**则跳过,那只是这个集群没用这个插件。两个例外:`ai-statistics` 缺了只丢指标,
一律跳过;`ai-proxy` 缺了**且凭证是默认来的**(没显式写 `upstreamAuthSecretRef`)也跳过 ——
一个从没部署过 ai-proxy、也从没指定过 Secret 的集群,就是 openresty 不收 key 的集群,
不该因为加了默认值就变成「fleet 拒绝发布」。**显式写了 `upstreamAuthSecretRef` 则是指令,照样失败。**

⚠️ 这个例外只在**默认的那个 Secret 存在**时才走到:凭证是先解析的,`openresty-api-keys` 不在
fleet 的 namespace 里就直接失败,根本到不了「容忍 ai-proxy 缺失」那一步。而一个没装 ai-proxy 的集群
通常也没有那个 Secret —— 那种集群要发布 fleet,得显式写 `upstreamAuthSecretRef: none`。

**`status.observedGeneration` 只在同步成功时推进**。它是 console 和 decision-gen 轮询的收敛信号,
失败时也推进就等于告诉它们「新的分流已经生效」,而实际上什么都没写、表还冻在上一次好值。

**`status.appliedExtraPlugins` 记下真正写过的透传插件**。从 spec 里删掉一个 key 时,reconciler
只看得见「现在有什么」,不记就撤不回来 —— 那条限流规则会继续在活路由上生效,而 CR 里已经没有它了。
这跟 ModelRoute 用 `appliedRouteKey` 处理改名是同一个理由。

**几个容易想当然的点**:

- **没写 `trafficPolicy` = 成员间平均分**,不是「全压给 `defaultMember`」。fleet 是有人把
  一组都在服务同一个模型的服务放到一个名字后面,所以「还没人决定怎么分」的诚实读法是「都用上」。
  否则给 fleet 加一块硬件在 console 上什么都不会发生:新成员显示 Ready 却一直闲着,
  要等 decision-gen 开口。**一旦写了 policy 就完全照写的来**,包括它没列的成员 —— 那时
  「没列」本身就是决策的一部分。
- **把权重全设 0 不等于停服**,等于「全压到 `defaultMember`」—— 这是把一个 fleet 排空而不删对象的
  唯一办法,所以它必须和「没有 policy」区分开,不能被当成「还没决定」而改成平均分。
- **`status.effectiveWeight` 报的是「实际在生效的占比」,不等于决策表里的 weight**。
  权重被显式全置 0 时,表里全是 0、靠 `defaultMember` 兜底转发,
  但那个成员实际吃掉 100% 流量 —— status 这时报 10000,不报 0。报 0 会让 decision-gen
  拿一个「看起来闲着、实际扛着全部流量」的成员去算下一轮。
- **权重按 tier 在「真正 ready 的成员」之间重新归一**,用最大余数法,每个 tier 恰好合计 10000。
  成员挂了它那份要**重新分配**,不能扣进黑洞;decision-gen 必须读 `status.members[].effectiveWeight`
  而不是自己上次写的值,否则是拿没发生过的流量算下一轮。
- **`members[].disabled` 是人工摘除的开关**,优先于 trafficPolicy:disabled 的成员直接不进决策表,
  哪怕 decision-gen 刚给它写了 8000 的权重。它放在 `members`(console 的子树)而不是做成
  「权重写 0」,正因为后者会被 decision-gen 下一轮按指标算回来 —— 一分钟后成员自己就回来了。
  它的份额和「不 ready」一样在 tier 内重新分配,status 的 `phase` 报 `Disabled` 而不是 `Degraded`
  (「有人摘掉的」和「自己坏了」要求的反应相反)。
  ⚠ **摘除时要用自己的 field manager**(`kubectl apply --server-side --field-manager=ops-<谁>`):
  SSA 的所有权细到 `members[]` 元素内部的单个字段,所以别人拥有的 flag 不会被 console 重写整个
  列表带走,console 想把它改回 false 会撞 409;而**用 console 自己那个 manager 去摘**,下一次
  常规 apply 就会静默清掉它。两个方向都在 cpu-16 上实测过
  (vllm 仓 `tools/modelfleet/ssa_killswitch_cpu16.sh`)。
- **不 ready 的成员整条不进表**,而不是进表带 weight 0 —— weight 0 仍是合法的溢出落点,
  往一个没有后端的成员溢出,会把「降级」变成「故障」。**唯一例外是 `defaultMember`**:
  插件按 id 在表里解析 `default`,查不到**不是降级,是整份决策表解析失败** ——
  而且不止这一个模型,`models.ForEach` 一出错就中断上抛,**所有模型的配置都不生效**;
  再叠加「一个插件加载失败会卡住这个网关上所有插件的配置下发」,一次成员故障就升级成全网关配置冻结。
  (证据:`modelsphere/higress` 的 `feat/ai-backend-router` 分支,
  `decisions/decisions.go:150-157` —— `default: %q is not one of the model's backends`。)
- **`matchRules` 在 WasmPlugin CRD 里是裸数组、没有 listType** → SSA 下是 atomic,
  apply 会整份替换、把网关 chart 写的规则全抹掉。所以这四个对象走 read-modify-write、
  按「规则绑的是哪条 Ingress」认自己那条,**内容没变就不写**(每次写都是一次全数据面的配置下发)。
- **孤儿引用只报不拒**:`trafficPolicy` 里引用了已被 console 删掉的成员,记在 `PolicyApplied`
  condition 上并忽略该条,不拒收整份策略 —— 拒了就是 console 的删除和 decision-gen 的旧策略互锁。
- **`stickiness` 在 apply 时直接拒**:ai-backend-router 目前只有 WeightedRandom、没有 hash picker,
  收下它等于配了个永远不生效的开关。
- **容量不在 CR 里声明,从 ModelRoute 读**:`status.members[].maxConcurrency` =
  `每实例并发 × 已发现后端数`(ModelRoute 的 `spec.nginx.peers[].maxConcurrency`,
  和那个 controller 给 CART 算动态并发用的是同一条规则,两边不可能对不上),
  `status.totalCapacity` 是各 **Ready** 成员的和。成员扩缩时自动跟着变,不用改任何字段。
  路由没声明上限时报 0 —— openresty 那边走 route 的 `default_max`,这里编一个数只会在
  console 上显示一个没人执行的值。

⚠️ **升级既有 release 时必须先 apply CRD 再重启 controller,顺序不能省**:`crds/` 不被
`helm upgrade` 更新,而「APIConsumer 这个 kind 服务不服务」是**启动时判定一次**的。漏了的话
reconciler 和网关巡检**都被跳过**、没人写 key-auth 的 `defaultConfig.consumers` —— 配上不再渲染
该字段的网关 chart,就是 `parsePluginConfig` 失败 + FAIL_CLOSE,**整个网关所有路由拒绝一切请求**。
补装 CRD 本身不会自愈(判定已经做过了),所以 controller 里有个看门狗:CRD 事后出现时它会退出,
靠重启把判定重做一次。
同一个机制还有一个更安静的版本:**CRD 没升级时 `spec.gateway.streamGuard` 会被 API server
静默裁掉** —— `disabled: true` 写进去被接受、然后被忽略,防护照旧开着。这个没法在代码里兜。

### 网关是别人的:`externalRoute` + `--managed-plugins`

默认形态是 **autoconfig 独占整个 Higress**:它建 Ingress、写 `key-auth` 的 allow 名单、
把上游凭证解析进 `ai-proxy`、写 `ai-statistics`、管 `model-binding` 的名字路由。
网关归平台所有时,这些都已经有主了 —— 路由选择、调用方鉴权、上游凭证、计费全是平台的。

两个旋钮,作用域不同,**不要当成一个「共享网关模式」**:

| | 放哪 | 管什么 |
|---|---|---|
| `spec.gateway.externalRoute` | **每个 fleet** | 规则挂到哪条路由上;填了就不建任何 Ingress |
| `--managed-plugins` | **每个装机** | 这个装机写哪些插件的规则 |

挂哪条路由天生是每个 fleet 各自的事,而「谁拥有这个网关」是装机形态 —— 同一个网关上两个
fleet 对「谁写 key-auth」给出不同答案,不是任何东西能收场的状态。

```bash
# 平台自有网关:只管分流和断流防护
--managed-plugins=ai-backend-router,ai-stream-guard
--extra-plugins-allowed=none
```

```yaml
spec:
  gateway:
    namespace: higress-system
    externalRoute: higress-system/platform-route-glm   # 必须写 <ns>/<name>
```

几条必须知道的:

- **`externalRoute` 一律写 `<namespace>/<ingressName>`**。Higress 给网关**自己 ns 内**的
  Ingress 命名时**不带 ns 前缀**、ns 外的带 —— controller 自己做这个归一化。写错那一种
  **匹配不到任何路由**,而 API server、Higress、本 controller **三边都没有任何报错**。
- **缩小 `--managed-plugins` 不等于「容忍插件缺失」**。共享网关上那些插件是**存在**的,
  走的是「存在就改」那条路:`nil` 配置会让 `upsertMatchRule` **删掉**平台给这条路由写的
  `key-auth` / `ai-proxy` 规则,`ai-statistics` 则被无条件覆盖。所以退出的办法是**那条
  entry 根本不进表**,不是 `tolerateMissing`。
- **名字写错直接启动失败**。`ai-statistic`(少个 s)会被读成「不要管 ai-statistics」,
  于是整个装机的 token 计费静默消失、任何地方都看不出来。
- **`key-auth` 不在集合里时,`externalRoute` 变成必填**。否则这边照样建出
  `llm-fleet-<name>`、却不给它写 allow 名单 —— 而这个网关默认**不拒绝**任何请求,
  那就是一条**开放路由**,不是一条关闭的。
- **`key-auth` 不在集合里时,四个 consumer 侧控制器都不再写入**(`APIConsumer` reconciler、
  `KeyAuthReconciler`、网关巡检、名字路由)。它们存在的目的就是写那一个插件,而
  `ourGateway()` 会认领网关 ns 下任何没打标签的 `key-auth` —— 不关掉就会去接管一个
  明确告诉它别碰的网关的 consumer 列表。这个判定**只能在启动时做**:它们在任何 fleet
  出现之前就已经在跑了,没有哪个 CR 字段拦得住。
  唯一保留的是**删除**:以前由本装机写入过的 `APIConsumer`,删除时仍会从 `key-auth` 里撤掉它
  自己 Secret 里的 key 并放行 finalizer,列表里其他内容(包括主人加在同名下的 key)一概不动。
  若我们写过的条目里还剩 Secret 里没有的 key(比如之后轮换掉的旧 key),对象会一直保留并报 `RevokeError`,按消息处理完才放行;
  还在的 `APIConsumer` 会显示 `Programmed=False/NotManagedHere` —— 改它的 Secret 不再影响网关。以前发布的名字路由
  (`llm-name-*`)在它指向的 fleet 都离开自建路由之后撤掉,之前不动,免得提前断了调用方。
- **两个参数显式传空值会启动失败**。空值多半是模板变量没渲染出来,按默认值理解就等于给了最宽的权限。
- **中途缩小 `--managed-plugins`** 时,本装机以前写在 fleet **自建路由**上的规则会撤一次
  (`ai-proxy` 那条带上游 key)。依据是 `status.appliedBuiltinPlugins`;从没管过的插件不碰。
- **`--extra-plugins-allowed` 决定 fleet 能碰哪些非内置插件**。`extraPlugins` 的用途是
  「加个 controller 不认识的插件、不用改 controller」,独立网关上这个决定权归 fleet 作者
  是对的;共享网关上射程里就包括了平台自己的 `model-router`、`model-binding`、鉴权和限流
  插件。变的是**谁来决定**,不是「还能不能决定」—— 所以决定权挪到装机,默认 `any`(现状不变)。
- **停流量的语义变了**:自建 Ingress 时是删掉它、网关回 404;这里只能撤自己的规则,
  请求会打到 openresty 上没有成员路径前缀的地址 —— **502,而且仅当那条路由指向
  openresty:8080 且没有 path rewrite 时才是 fail-closed**。彻底停是路由主人的事。
- **路由主人要先同意**:目标 Ingress 必须存在,并带上
  `routing.modelsphere.dev/allowed-fleet: "<fleet 的 ns>/<fleet 名>"`。没有这一条,任何能写
  ModelFleet 的人都能改写网关上任意一条路由的决策表。注解**丢了**只报错、保留现有规则
  (多半是误删),写成不合法的值也一样;注解**改成别的 fleet** 则视为移交,本 fleet 立即撤掉自己的规则,不管它的
  spec 此刻指向哪、能不能同步成功 —— 所以两个 fleet 可以互换路由。
- **路由上已有别人写的同插件规则时,拒绝挂载**,消息里会列出是哪些插件。规则是整条替换的,
  覆盖了就还不回去。要么路由主人先删掉,要么 fleet 不配那个插件。例外是断流防护和
  `ai-statistics`:主人自己有规则就用主人的,fleet 照常同步,状态里写明(`StreamGuardActive=False/OwnersRule`)。挂载之后主人又在同一插件里加了一条同路由的规则,也会报错,
  两条都不动 —— 规则上没有作者标识,分不出哪条是谁的;要主人删掉一条才会继续。
- **`externalRoute` 不能指向 `llm-fleet-<name>` 这个名字**,那是本 controller 给自建 Ingress 用的;
  撞名但不是它建的 Ingress,它不会删;上面若有它写的规则,会报错并保留那些规则,
  但不影响撤掉 fleet 在其他路由上的规则。
- **同一个 modelName 可以挂多条外部路由**(每条一个 fleet);自建路由仍然一个 modelName 只能有一个。
- **`key-auth` 归本装机管时,`externalRoute` 会被拒绝**。allow 名单若是我们写的,fleet 离开
  这条路由时就得撤掉它,而路由还活着 —— 那就成了开放路由。
- **一条路由同一时刻只属于一个 fleet**(规则是整条替换的)。前一个 fleet 的规则撤干净之前,
  后一个会被拒绝并在消息里看到前者的名字。
- **清理只看 `status.appliedExternalRoutes`**:写规则之前先记下网关 ns、路由和插件,撤掉之后才
  划掉。spec 只说明想要什么,不能证明写过什么;在别人的路由上撤一条不是自己写的规则,
  就是删别人的。
- **迁移是先立后破**:新路由的规则全部写成功后,才拆 fleet 自己的 Ingress 和旧路由上的规则。
- **`StreamGuardActive` condition**:断流防护到底有没有在这条路由上跑,以及没跑的原因
  (`Active` / `ActiveFromExtraPlugins` / `PluginAbsent` / `NoDetectors` / `DisabledBySpec` /
  `OverrideNotWritten` / `WriteFailed` / `AllMembersDisabled` / `RouteNotHeld` / `NotManagedHere`)。
  插件缺失原先是**静默**的 —— 从外面看,「这条路由没防护」和「有防护」长得一模一样。
  告警规则匹配 condition,匹配不了散文。

**CRD 装在 chart 的 `crds/` 目录,而 `helm upgrade` 不会更新它** —— 以后给 ModelFleet 加字段,
升级 autoconfig 不生效,必须单独 `kubectl apply --server-side -f` 那份 CRD。
漏了这一步而装机又设了 `--managed-plugins` 时,fleet 会报 `GatewaySynced=False/CRDOutdated` 并停止同步
(线上路由保持原配置,禁用全部成员和删除仍然有效);默认参数不受影响。
更换 `gateway.namespace` 也需要新 CRD:写规则之前要先把目标 namespace 记进 `status.appliedGatewayNamespaces`,
规则撤干净了才划掉,这样写到一半又换地方时,中间那个 namespace 也清得掉。旧 CRD 存不下这个字段,迁移会报
`CRDOutdated`、什么都不写;不换 namespace 的 fleet 不受影响。
例外:旧 CRD 上**从没同步成功过**的 fleet 换 namespace 不会被拦,上一处写了一半的规则要手工清 —— 所以先更新 CRD。

## APIConsumer CRD

「谁能调这个网关、用什么 key」。`ModelFleet.gateway.authConsumers` 只写**名字**(这条路由放谁进来),
而**有哪些调用方、各自的密钥是什么**是整个网关一份 —— 它在 key-auth 的 `defaultConfig.consumers` 里,
以前由网关 chart 渲染,**加一个租户 = 改 values + 发版**。`APIConsumer` 把它变成一个对象:

```yaml
apiVersion: routing.modelsphere.dev/v1alpha1
kind: APIConsumer
metadata: {name: tenant-a, namespace: llm-route}
spec:
  gateway: {namespace: higress-system}  # key-auth 所在 ns,也是聚合的分组键
  credentialsSecretRef: tenant-a-keys   # 本 ns 的 Secret;【每个 value 都是一把可用的 key】
```

reconciler 把同一个网关下所有 `APIConsumer` 聚合、按名字排序,一次写进那个 `key-auth` 的
`defaultConfig.consumers`。**一个对象一个写入方、一个字段一个写入方**,和 ModelFleet 同一套模型。

**轮换**就是「Secret 里加第二个 value → 等调用方换过去 → 删掉旧的」,中间没有两把 key 都不好使的窗口。
加 key 最慢一个 resync(60s)生效;改 `APIConsumer` 对象本身是立即的。**没有**对 Secret 的 watch:
那会给全集群 Secret 开 informer,正是这个 controller 刻意避开的(它只有 `secrets: get`、且不走缓存读)。

⚠️ **撤销(从 Secret 里删掉一个 value)也是同一个 60s 口径** —— 这件事比"加 key 慢一分钟"要紧:
key 泄露要立刻失效时,光改 Secret 最长还有一分钟能继续用。**要立刻生效就动对象本身**
(改一个 annotation 即可,如 `kubectl annotate apiconsumer <名字> rotated-at=$(date +%s) --overwrite`),
下一秒就会 reconcile。
⚠️ 注意 annotation 改动**不会推进 `metadata.generation`**(带 status 子资源的 CR 只在 spec 变化时推进),
所以 `status.observedGeneration` 不会动 —— 也就是说**这条路子没法用 observedGeneration 来确认已生效**,
得看 `status.lastSyncTime` 或直接去网关上核 consumer 列表。要确认收敛的紧急场景,改 spec 里的字段
(或直接 `kubectl delete apiconsumer`)比改 annotation 更合适。更彻底的是直接 `kubectl delete apiconsumer <名字>`:
删除走 finalizer,key 在对象消失之前就已经从网关名单里撤掉了。

渲染出的 credential 带 `Bearer ` 前缀(Secret 里存裸 key 即可):key-auth 比较的是
**整个 Authorization header 原值**,不剥前缀、不 trim,配裸 key 的话标准客户端全部 401。
⚠️ **同一个 key 不能给两个 consumer 用** —— key-auth 遇到重复 credential 会
`return false` 整份配置解析失败,而插件是 `FAIL_CLOSE`,后果是**整个网关所有路由全部拒绝**,
不是"其中一个不生效"。渲染层会拒掉这种配置(报错只给 consumer 名和下标,不带 key 值)。

**ai-stream-guard(重复检测截断)默认对每条 fleet 路由开启**,`gateway.streamGuard.disabled: true`
是显式退出。它**不走 `extraPlugins`**,理由是层级:`extraPlugins` 由建 fleet 的人逐个填,
而「默认都该有的防护」一旦要人记得写,照抄老 YAML 建的新模型就静默没有保护。默认值归 controller,
`extraPlugins` 归「这一个 fleet 要的不一样」。
autoconfig 把插件 `defaultConfig` 的内容**复制**进每条路由的规则,所以阈值只存在于 chart 一处、
改了最慢一个 resync(30s)传到所有路由。**不是写空规则让插件继承** —— `defaultConfigDisable: true` 时
Higress controller 根本不下发 `defaultConfig`,空规则到达插件时全局是空的、会被拒(集群实测,
而我最初按插件自己的 `parseRuleConfig` 推断写了空规则:那个推断对插件成立、对「什么东西到达了插件」沉默)。
关掉是**撤掉规则**,不是写另一份配置;chart 没配 detectors 时**也撤掉规则**并在 `GatewaySynced` 上说明。
⚠️ **chart 的 `defaultConfig` 必须有非空 `detectors`**:插件拒绝 detectors 为空的配置(包括从全局继承到的空),
而**一个插件加载失败会卡住该网关上所有插件的配置推送**。
插件对象不存在时**容忍**(只是少了防护,不像 key-auth 那样是 401),同步照常成功。

**与网关 chart 的契约**(`modelsphere/helm-charts` 的 `charts/higress-llm`,双方都依赖,改一边会坏另一边):

- **chart 不再渲染 `defaultConfig.consumers`,这个字段整个归 autoconfig。** 它继续渲染
  `keys` 和 `global_auth`,那两个仍归 helm —— `defaultConfig` 是**字段级**跟踪的(实测:
  managedFields 里 `f:defaultConfig` 下面是 `f:consumers`/`f:keys`/`f:global_auth` 三条独立路径),
  不是一个原子块,所以两边各写各的层级不会互相覆盖。
- **key-auth 没有 `consumers` 这个键 = 整个网关拒绝一切请求。** `key_auth` 的
  `parsePluginConfig` 在 `consumers` 和 `credentials` 都不存在时 `return false`,而那个插件是
  `FAIL_CLOSE`。所以这个 controller **必须**保证该键存在,哪怕是空列表 —— 这就是
  `KeyAuthReconciler` watch key-auth 本身的原因:全新安装时集群里**一个 APIConsumer 都没有**,
  只 watch APIConsumer 的话零对象就是零 reconcile,那个键永远不会被写。
  ⚠️ 同理:**新 chart 不能部署到还没升级 autoconfig 的集群**(旧版既不被触发、也不补写该键 →
  网关 FAIL_CLOSE 且不自愈)。helmfile 侧已用 `semverCompare` 门禁 + `needs` 保证顺序。
- **autoconfig 只写「自己的」网关**,三种判据取其一:① key-auth 上带
  `routing.modelsphere.dev/consumers: autoconfig` 标签(**chart 打的**,这是给「装在
  higress-system 以外、且还没有任何 fleet/consumer」的首装场景用的);② 有 APIConsumer 或
  ModelFleet 把该 namespace 指为自己的 gateway;③ 默认 namespace `higress-system`。
  ③ 是过渡兜底 —— 没有标签的 chart 版本在首装时会让网关 FAIL_CLOSE,那比「往
  higress-system 里一个没人指名的 key-auth 写东西」更糟;**等带标签的 chart 发布后应当去掉 ③**。
  不限制范围的话,就等于给别人团队自己 namespace 里的 Higress 加 `consumers` 并夺走那个字段。
- **绝不往带顶层 `credentials` 的 key-auth 里写 `consumers`**:`key_auth` 接受 `consumers`
  **或**顶层 `credentials`,两者并存会拒绝整份配置 —— 那种网关按定义不是 autoconfig 建的,
  写进去会把它打死。有我们的东西要写时报错说明,没有时直接放手。
- **一个 key 只能属于一个 consumer。** `key_auth` 遇到重复 credential 会 `return false`、
  整份配置解析失败 —— 加上 FAIL_CLOSE,后果是**整个网关所有路由全部拒绝**,不是「其中一个不生效」。
  渲染层会拒,但别指望它兜住所有写法。
- **凭据渲染成带 `Bearer ` 前缀**(Secret 里存裸 key 即可):`key_auth` 比较的是**整个
  Authorization header 原值**,不剥前缀、不 trim。配裸 key 的话标准客户端全部 401。

**适配已有条目**(迁移时用):建一个 `APIConsumer`,名字与 live 里那个 consumer 相同,Secret 里放
**它现在用的那把 key**。要求「携带现有全部凭据」不是形式主义 —— 它是这个名字的归属证明:
`consumerName` 是自由字段、对象可以建在任意 namespace,没有这道证明,任何人写
`consumerName: tenant-a` + 自己的 key 就继承了 `tenant-a` 被允许的所有路由。适配完成后再换 key,
那是「轮换」,此时条目已归自己、不需要再证明。
名字被两个新对象同时争用时,**谁都拿不到** —— 让先到的胜出等于按列表顺序仲裁「谁是 tenant-a」。

**两条写入安全规则**(这个改动最危险的地方,都是「宁可不写」):

- **一个坏对象不连累别人,但绝不因此摘掉任何活 key**。名单里少一个 consumer,就是那个调用方下一个
  请求 401 —— 所以某个 `APIConsumer` 的 Secret 读不到时,**它在网关里的那条已有条目原样留着**
  (key 继续有效),其余人的增删改照常进行,失败报在那个对象自己的 `Programmed` 上。
  **「原样留着」只对能证明属于它的条目成立** —— 判据是 annotation `routing.modelsphere.dev/managed-consumers`
  (我们写网关的那一次就把名字记进去了,所以 status 没写成功也不影响),**不是「名字对得上」**:
  否则谁都能用「指向 chart 渲染的 consumer 名 + 一个不存在的 secretRef」把别人的条目认领走。
  同理,**一个对象的问题一律只让它自己付代价**:撞名、与结转条目撞 key、证明不了的认领,
  都是把它剔出这一轮并把原因写在它自己身上,而不是拒绝整轮(拒绝整轮就等于谁都不能轮换或**吊销**
  key,包括吊销一个已泄漏的 —— 这一类错在这个 PR 里反复出现过,每次都是「一个对象的问题变成全网关的问题」)。
- **不能把名单写空**,除非这个网关的名单**本来就是我们写的**(有 `APIConsumer` 的
  `status.appliedGatewayNamespace` 指着它)。「删掉最后一个 consumer」和「还没迁移、名单还是 chart 渲染的」
  从期望态看一模一样(都是零个对象),而后者写空 = 全站所有路由对所有人 403。

⚠ **不要给租户 `apiconsumers/status` 的写权限**:归属判定看 `status.appliedGatewayNamespace`
+ `status.consumerName`,能改 status 就能让自己变成某个名字的「在位者」从而跳过持有证明。
`spec` 可以给(那是自助改 key 的入口),`status` 只能 controller 写。

⚠ **它给的是「源头唯一、可在线轮换、不用发版」,不是「密钥不可见」**:key-auth 的配置是经 ECDS 推下去的
一段 blob,插件没有读 Secret 的能力,所以密钥最终仍然明文躺在 `WasmPlugin` 对象里 ——
能读网关 ns 下 WasmPlugin 的人就能读到所有 key。要真正隐藏得换插件能力,是另一件事。

**迁移要和网关 chart 一起做**:chart 摘掉 `consumers` 的渲染(保留 `keys` 占位与 `global_auth`),
和这次摘 `matchRules` 同一种拆法。在 chart 还在渲染、而 `APIConsumer` 一个都没建的中间状态下,
上面第二条规则保证这个 controller 不会去动那份名单。

### 按调用方绑定模型名(`spec.models`)

同一个名字对不同调用方可以指不同的 fleet,同一个 fleet 对不同调用方也可以叫不同的名字:

```yaml
kind: APIConsumer
metadata: {name: tenant-a, namespace: llm-route}
spec:
  credentialsSecretRef: tenant-a-keys
  models:                                  # 名字在本对象内唯一(API server 校验)
  - {name: qwen,        fleet: qwen-fast}  # tenant-b 可以把 qwen 绑到 qwen-slow
  - {name: qwen3.5-35b, fleet: qwen-fast}  # 同一个 fleet 的另一个名字
```

- **不写(或为空)**:和以前完全一样,按各 fleet 的 `gateway.authConsumers` 用 fleet 自己的 `modelName` 调。
  空列表不能表示「什么都不能调」:客户端写回一个空列表,读回来就是没有这个字段。
- **写了,且至少一条生效**:这个调用方**只能**用它绑的名字,`authConsumers` 对它不再生效;fleet 自己的
  `modelName` 也要绑了才能用。
- **写了,但全部被拒**:和不写一样,`authConsumers` 照旧生效。没生效的绑定不改变任何 allow list ——
  否则别人删了一个 fleet、把它改成公开、或者新建了一个同名的 fleet,都会让这个调用方在**所有** fleet 上
  401,不只是那一个名字。被拒的原因照样写在 `status.models` 里。
- **拒绝**(写在 `status.models`,`ModelsResolved=False`,被拒的绑定哪儿也不路由):fleet 不在本 ns
  (`FleetNotFound`)、在别的网关(`FleetOnAnotherGateway`)、是公开路由 `["*"]`(`FleetIsPublic`,公开路由上
  没有经过认证的调用方可绑)、挂在网关自有路由上(`FleetOnExternalRoute`)、名字是另一个 fleet 的 `modelName`(`NameIsAnotherFleet`)、同一个 consumer 名被
  两个对象占用(`ConsumerNameConflict`)。下面三条只拒**别名**(不是 fleet 自己 `modelName` 的名字),绑 fleet
  自己的 `modelName` 不受影响:网关缺 `key-auth`、`model-binding` 或 `ai-proxy` 插件(`BindingPluginMissing`)、
  fleet 在网关自己的 ns 里(`FleetInGatewayNamespace`:Higress 给网关 ns 里的 Ingress 起路由名时不带 ns,
  名字路由的 `<ns>/<name>` 规则匹配不上)、fleet 写了 `upstreamAuthSecretRef: none` 或本装机不管 `ai-proxy`(`FleetHasNoModelMapping`:
  没有 ai-proxy 规则,也就没有 `modelMapping` 把别名换成 fleet 的 `modelName`,ai-backend-router 会回 404)。另有一个只出现在 status 里的原因:绑定本身合法,但这一轮它的名字路由没能发布
  (`NameRouteNotPublished`,比如写不了 `llm-name-unresolved` Service,原因见 message),此时
  `accepted: false`;这是暂时的,下一轮会重试,allow list 不跟着它变。

**网关上是什么样(两段路由,fleet 仍是所有按 fleet 配置的单位):**

| 对象 | 谁写 | 作用 |
|---|---|---|
| `llm-fleet-<fleet>`(已有) | fleet reconciler | 匹配 `x-higress-llm-model: <modelName>`;key-auth 放 `authConsumers` 里**没有**绑定的 + 绑了这个 fleet 自己名字的 |
| `llm-fleet-<fleet>-bound` | fleet reconciler | 匹配 `x-higress-llm-fleet: <ns>/<fleet>`,后端同上;key-auth 只放用别的名字绑了这个 fleet 的。公开 fleet 没有这一条 |
| `<fleet 所在 ns>/llm-name-<hash>` | name-route reconciler(每个网关一份,用 `routing.modelsphere.dev/gateway` 标签认领) | 每个「不是任何 fleet 的 modelName」的绑定名一条:匹配名字;key-auth 放绑了这个名字的;`model-binding` 规则把每个调用方映射到它的 fleet。**后端是没有 endpoint 的 `llm-name-unresolved`**:还停在这条路由上的请求没被解析过,ai-proxy 也没换 key,绝不能到引擎 |

`model-binding`(AUTHN 300,在 key-auth 之后)设置 `x-higress-llm-fleet`、移走 `x-higress-llm-model`,
Envoy 重新选路,请求落到 fleet 的 bound 路由上,之后所有插件用的都是这个 fleet 的规则。每个 fleet 的
`ai-proxy` 规则带 `modelMapping: {"*": <modelName>}`,引擎和 ai-backend-router 看到的永远是 fleet 自己的名字。
所以别名只能绑到有 ai-proxy 规则的 fleet 上:`upstreamAuthSecretRef: none` 的 fleet 没有这条规则,别名会被拒。
不给它补一条不带 key 的 ai-proxy 规则:没配 `apiTokens` 时 ai-proxy 会把客户端自己的 `Authorization`
(网关发给调用方的 key)原样转给 openresty。

**依赖网关侧**:`higress-llm` 0.1.2 起在所有插件之前剥掉客户端带的 `x-mse-consumer`、`x-higress-llm-fleet`、
`x-higress-requested-model`;`model-binding` 插件(`FAIL_CLOSE`,全局配置 `{"bindings": {}}`)。
顺序和 fleet 一样:**先写规则再建路由,先撤路由再撤规则**。

- **名字路由不能放在网关自己的 namespace**:Higress 给 system namespace 里的 Ingress 生成的路由名不带
  namespace,写成 `higress-system/<名字>` 的 match rule 永远匹配不上 —— 那条路由就没有 key-auth、也没有绑定。
  所以名字路由和它的 dead-end Service 放在目标 fleet 的 namespace。
- **只有「网关真正装了它的 key」的对象说了算**:`Programmed=True` 且 `status.consumerName` 等于它的名字。
  两个对象抢同一个 consumer 名时,consumer reconciler 保留在位的那个;另一个的绑定一律
  `ConsumerNotProgrammed`,既不能改这个 consumer 的流量去向,也不能把它从 allow list 上拿掉。
- **绑定本身就是授权**:能写某个 namespace 的 `APIConsumer`,就能把这个调用方绑到该 namespace 的任意非公开
  fleet,不需要 fleet 的 `authConsumers` 同意。APIConsumer 的写权限因此是一道授权边界,RBAC 要按这个给。
  fleet 一侧在 `status.boundConsumers` 里能看到谁通过绑定能调它。
- **绑定不能跨 namespace**:`fleet` 只在调用方自己的 namespace 里找。这也是上一条授权的边界。
- **`gateway.authConsumers` 已标为 deprecated**:有生效绑定的调用方不看它,它只能放人、拦不住人。它还留着,
  是因为有两件事绑定还表达不了:公开路由 `["*"]`(绑到公开 fleet 会被拒),以及跨 namespace 授权
  (key-auth 的 consumer 是全网关的,`authConsumers` 可以写另一个 namespace 里的 APIConsumer 的名字)。**替换或重命名一个被绑定的 fleet:先建、再切、最后删。** `metadata.name` 改不了,重命名就是删了再建;绑定
指向的是 `<namespace>/<metadata.name>`,先删再建会让所有绑了它的调用方在中间这段时间 `FleetNotFound`。

1. 用新的对象名建新 fleet,`modelName` 先用一个临时名(同一网关上 `modelName` 必须唯一,和旧 fleet 重名会被拒)。
2. 把每个调用方 `spec.models[].fleet` 改指新对象(看旧 fleet 的 `status.boundConsumers` 找全)。绑定名不变,客户端无感。
3. 旧 fleet 排空后,把 `modelName` 挪到新 fleet,再删旧的。

需要两个 CRD 都在:没有 APIConsumer CRD 时
fleet 只看 `authConsumers`,也不 watch APIConsumer。

## 消费方接入

autoconfig 只负责把配置**写进已有的 ConfigMap**(不创建 chart、不创建 ConfigMap);消费方各自 chart 建初始
ConfigMap + reload/hagate sidecar + Service 门控,并把对应 ConfigMap 挂进自己的 pod。
`autoconfig-reload` / `autoconfig-hagate` 两个 sidecar 镜像由本仓构建,消费方跨仓引用。三个消费方一览:

| 消费方 | autoconfig 写的 ConfigMap → 挂载文件 | reload sidecar |
|---|---|---|
| **openresty** | `openresty-conf` → `conf.d/routes/session_route_<route>.conf` | ✅ `--process "nginx: master"` + `--sock-dir` |
| **cart**(cache-aware-router) | `cart-config` → `configs/config.yaml`(只重填 `workers` 段) | ✅ `--process cache-aware-router` |
| **监控** | `monitor-conf` → `conf.d/<model>.monitor.conf` | ❌ 自身每 60s 热加载 |

### openresty

- **ConfigMap 交付(为什么挂子目录)**:ConfigMap 整卷挂会覆盖整个目录,而 `.conf` 和 `lua/` 同在 `conf.d/`。
  所以把 `session_route*.conf` 移到子目录 **`conf.d/routes/`**,ConfigMap(`openresty-conf`)只挂到那里;
  `lua/` + `router_locations.inc` + `nginx.conf` + **8080 dispatch(`session_base.conf`)** 仍烤镜像。
  `nginx.conf` 的 include 从 `conf.d/*.conf` 改成 `conf.d/routes/*.conf`(`lua_package_path` 不变)。
- **路径路由(单一对外端口)**:
  - 镜像 baked 一个 `listen 8080` 的 dispatch server,按请求路径首段 `/<route>/`
    运行时派生到 per-model server 的 unix socket(`<prefix>/sock/<route>.sock`)—— 单一对外端口、零映射表。
  - per-model server 只 `listen unix:.../<route>.sock`(不占 TCP 端口),故 `spec.nginx.route` = 外部路径 key
    = socket 名;autoconfig 生成的 `session_route_<route>.conf` 里就是这个 socket listen。
  - dispatch 把打 8080 的真实客户端 IP 经 `X-Real-IP` 透传,per-model `set_real_ip_from unix:` 还原
    `$remote_addr` → `allow 127.0.0.1` 的调参端点仍只对 in-pod 本地开放。
- **reload sidecar**:`--process "nginx: master"` + **`--sock-dir`**。

### cart

- **ConfigMap 交付**:整卷挂 `cart-config` → cart 启动 `-c configs/config.yaml`。底稿(`server`/`cache`/`health`)
  由 CART chart 的 `values.baseConfig` 建在此 ConfigMap,autoconfig 只重填 `workers` 段。
- **reload sidecar**:`--process cache-aware-router`。

### 监控

- **ConfigMap 交付**:整卷挂 `monitor-conf` → `conf.d/<model>.monitor.conf`(多模型共享,每模型一个 key)。
- **无 reload sidecar**:自身每 60s 热加载,不需要 SIGHUP(区别于 openresty/cart)。

### reload sidecar 接入(openresty / cart 通用)

机制见上「reload —— 配置热重载」。接入 = 消费方 pod 加一个 `autoconfig-reload` 容器
(`shareProcessNamespace: true` 才能发 SIGHUP + 输出 ConfigMap **整卷挂**到 `--watch`),args:

```yaml
# openresty
args: ["--watch","/watch","--process","nginx: master","--sock-dir","/usr/local/openresty/nginx/sock"]
# cart
args: ["--watch","/watch","--process","cache-aware-router"]
```

## 构建(三个镜像)

多阶段 build:golang builder 编译 → 产物打进运行期基础镜像。**不 vendor**;
`go.sum` 入库 + `GOSUMDB=off` 保证可复现,`GOTOOLCHAIN=local` 防联网拉工具链。

基础镜像与 goproxy 都是 `ARG`,**默认走公网**,clone 下来即可构建:

```bash
docker build                        -t autoconfig:dev        .   # controller(cmd/)
docker build -f Dockerfile.reload   -t autoconfig-reload:dev .   # reload sidecar
docker build -f Dockerfile.hagate   -t autoconfig-hagate:dev .   # hagate sidecar
```

| ARG | 默认 | 说明 |
|---|---|---|
| `GO_BASE` | `golang:1.23.3-alpine3.20` | 编译阶段基础镜像 |
| `RUNTIME_BASE` | `python:3.12-alpine` | 运行期基础镜像 |
| `GOPROXY` | `https://proxy.golang.org,direct` | 依赖代理 |

在内网 / 受限网络里换成镜像缓存:

```bash
docker build \
  --build-arg GO_BASE=<registry>/library/golang:1.23.3-alpine3.20 \
  --build-arg RUNTIME_BASE=<registry>/<project>/python:3.12-alpine \
  --build-arg GOPROXY=<your-goproxy> \
  -t autoconfig:dev .
```

`Makefile` 的 `make docker-build` 已带上这组参数(`BUILD_ARGS` 变量可覆盖,走公网时
`make docker-build BUILD_ARGS=`)。CI 在打 git tag 时自动构建并推送三个镜像,
chart 的 `version` / `appVersion` 同步成该 tag —— `values.yaml` 的 `image.tag` 留空即回落到
`appVersion`,**不要在 values 里写死版本号**。

本地快速验证:`go build ./cmd/...`。

## 测试

```bash
make test        # 代码生成 + fmt + vet + go test ./...
```

`test/e2e/` 下是端到端脚本,需要一个可用的 k8s 集群(`kubectl` + `helm`),覆盖:
CRD controller 的发现分桶 / 渲染内容 / status / 扩缩跟随 / fail-safe / finalizer 清理,
以及真 openresty + 真 CART 经 helm chart 的接入(真 reload 热更、路径路由 unix socket、
`openresty -t` 校验、master-standby failover)。脚本默认值用环境变量覆盖,
鉴权 key 等敏感项需显式提供(未设置会直接报错退出,不带默认值)。

## 开发布局(kubebuilder / operator-sdk v4)

标准 operator 布局:`PROJECT` + `Makefile` + `api/v1alpha1`(带 kubebuilder marker 的类型)
+ `internal/controller`(reconciler)+ `internal/{discovery,sink,hagate,reload}`
+ `config/`(kustomize:crd/rbac/manager/default/samples)。

**改了 `api/` 类型或 `+kubebuilder:` marker 后**,跑生成、提交生成物(CI 不跑生成,只编译):

```bash
make generate manifests    # controller-gen 生成 deepcopy + config/crd/bases + config/rbac/role.yaml,并同步 CRD 到 helm/crds
make test                  # 生成 + fmt + vet + go test
```

工具用 `go run ...@version`(见 Makefile),不装二进制、不入库。

**部署两条路都可**:生产用 **Helm**(modelsphere/helm-charts 的 `charts/autoconfig`);kustomize 用
`make deploy`(`config/default`)。两者的 CRD/RBAC 同源(都来自 `config/` 的生成物)。

**Release.** The chart is maintained in modelsphere/helm-charts only. After tagging a release
here, open a PR there that copies `config/crd/bases/routing.modelsphere.dev_*.yaml` into
`charts/autoconfig/crds/`, puts the `rules:` block of `config/rbac/role.yaml` into
`charts/autoconfig/files/controller-rules.yaml`
(`awk '/^rules:/{p=1;next} p' config/rbac/role.yaml`), and bumps the chart's
`version`/`appVersion` to the tag.

## 注意(踩坑)

- **ConfigMap 必须整卷挂**(非 subPath)才会随更新自动同步;kubelet 同步有 **~1min 延迟** —— 对 peer 更新可接受
  (health-timer + proxy_next_upstream 兜过渡),对 CART 反而是天然去抖(reload 会重建 radix tree)。
- **fail-safe**:发现结果为空绝不写空(CART 拒绝空 workers;openresty 会丢全部流量)。
- **reload 找 pid 只比 argv[0]**(不是整条 cmdline,也不用 comm —— comm 截断 15 字符):否则 sidecar 自己的
  `--process nginx: master` 参数会自匹配。规则:argv[0] 相等 / basename 相等 / 以 match 开头
  (nginx master 的 argv[0] = `nginx: master process ...`)。
- **env 名别撞 k8s Service 注入**:若有名为 `cart` 的 Service,k8s 会注入 `CART_PORT=tcp://...`;
  autoconfig 的 env 前缀统一 `PS_`。

### 为什么限流的默认 key 不是 `$binary_remote_addr`

生产链路是 dispatch(`:8080` TCP)→ `proxy_pass` 到 **unix socket** → 各路由的 server 块。
在 unix socket 那一跳上没有 IP,实测路由层拿到的是:

```
经 dispatch → unix socket:  remote_addr=[unix:]  xff=[127.0.0.1]  xrealip=[127.0.0.1]
客户端带 XFF 时:            remote_addr=[unix:]  xff=[203.0.113.7, 127.0.0.1]
直连对照(不经 socket):      remote_addr=[127.0.0.1]
```

`$remote_addr` 恒等于字符串 `unix:` —— 每个请求算出同一个 key,
`limit_conn 4` 就成了「整个服务同时只许 4 条」,而不是「每 IP 4 条」。
这与外层是不是网关无关,是 dispatch→路由走 unix socket 这个结构决定的。

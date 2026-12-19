# Kamaji provider：将 TenantControlPlane 部署到租户命名空间

## 1. 背景介绍

ACP 4.5 的 Kubernetes 1.36 global 要求 CAPI 资源留在 `cpaas-system`，每个集群的控制面与独立 etcd 放在预先创建的 `<cluster>`。本文以 provider `dev/v0.19.0`（`c476f85`）为基线。

当前 provider 在 KamajiControlPlane（KCP）所在命名空间创建同名 TenantControlPlane（TCP），用 ownerReference 关联两者。跨命名空间后，Kubernetes 不允许这种属主关系，原有事件监听和垃圾回收也不再适用。仅改 TCP 的 namespace 会破坏更新和删除流程。

## 2. Reviewer Brief

- **接口**：沿用部署文档中的 `cpaas.io/tcp-namespace`。不增加 KCP spec 字段，不把同一 global 伪装成远端集群。远端路径需要 kubeconfig，且将 TCP 命名为 `kcp-<UID>`，不满足同名要求。
- **不可变性**：推荐在 global 使用 Kubernetes 原生 ValidatingAdmissionPolicy（VAP）和 Binding 比较新旧对象。与 validating webhook 相比，无需额外服务、证书和可用性保障；代价是安装包必须包含策略和绑定。只在 reconcile 中报错无法阻止非法更新落库，CRD 的 CEL 校验也无法读取根对象的任意 annotation。
- **删除安全**：宁可保留 KCP 并报告归属冲突，也不接管或删除来源不明的 TCP。KCP UID 标识来源，TCP UID 用于删除前置条件，两者不可互换。

## 3. 目标与非目标

支持同一 global 内跨命名空间的创建、更新、状态回流、凭据复制及回收。未指定目标时保留原行为；保留已有 ExternalClusterReference（ECR）路径。

不迁移已创建的 TCP，不创建或回收租户命名空间、DataStore、etcd、TLS Secret，不修改 Kamaji、SSH provider 或 CAPI 的接口。本文只覆盖部署文档第 12.1 节第 2 项。

## 4. 总体设计

以集群 `demo` 为例，用户仅在创建 KCP 时增加以下注解（节选）：

```yaml
metadata:
  namespace: cpaas-system
  name: demo
  annotations:
    cpaas.io/tcp-namespace: demo
```

| 对象 | 位置 | 管理方式 |
|---|---|---|
| CAPI Cluster、KCP | `cpaas-system/demo` | 保留 Cluster 到 KCP 的属主关系 |
| TCP | `demo/demo` | provider 写来源注解，用 KCP finalizer 管理回收 |
| 控制面 Deployment、Service、源凭据 | `demo` | Kamaji 根据 TCP 管理 |
| `demo-ca`、`demo-kubeconfig` | `cpaas-system` | provider 从 TCP 所在命名空间复制，属主仍为 KCP |

provider 统一解析目标，创建、事件映射和删除使用同一套规则。跨命名空间路径使用本地客户端，不启用 ECR 的远端客户端、索引或 finalizer。

## 5. 详细设计

### 5.1 目标选择与准入

| 输入 | 处理 |
|---|---|
| 无目标注解、无 ECR | 原同命名空间路径，保留 ownerReference 和 `Owns(TCP)` |
| 显式指定 KCP 自身命名空间、无 ECR | 与未指定等价 |
| 合法的其他命名空间、无 ECR | 目标为注解值，TCP 名称等于 KCP 名称 |
| 仅有 ECR | 沿用远端路径 |
| 注解为空、不是合法的 Namespace 名称，或与 ECR 同时出现 | 拒绝请求；控制器遇到非法存量对象时也停止写入并报错 |

在 `config/` 提供 `admissionregistration.k8s.io/v1` 策略和绑定。匹配 `controlplane.cluster.x-k8s.io` 的 `kamajicontrolplanes` 主资源 CREATE、UPDATE，不匹配 status 子资源或 DELETE。策略使用 `failurePolicy: Fail`，绑定使用 `validationActions: [Deny]`。

- 分别从新旧对象解析有效目标：注解不存在时取对象自身 namespace。UPDATE 要求两者相等；拒绝从默认改到租户、租户 A 改到 B、删除注解退回默认。显式自身与缺省之间可切换。对没有注解的既有 ECR 对象不增加远端目标约束。
- 允许更新版本、副本、其他注解和 finalizer。处理整个 annotations map 不存在的情况，不能只检查新对象是否带注解。
- ACP 中跨命名空间写入只允许受信任的平台组件或管理员发起。部署策略将来源限制在 `cpaas-system`，目标限定为 与 KCP 和所属 Cluster 同名的专用命名空间（不允许 `default` 或 `kube-` 开头的名称）。同命名空间和 ECR 不受该命名约束。来源注解是归属标记，不是授权凭据；租户不能获授修改 TCP、控制面 Secret 或平台 KCP 的权限。

### 5.2 创建与更新

1. 在 `controllers/kamajicontrolplane_controller.go` 保留正常创建所需的 Cluster、暂停检查。对跨命名空间 KCP，先以资源版本保护的更新持久化 `cpaas.io/tcp-cleanup` finalizer，保留其他 finalizer。写入失败不创建 TCP；写入成功后重新入队。再次调谐时确认 KCP UID 未变、未进入删除且 finalizer 已存在。
2. 在 `controllers/kamajicontrolplane_controller_tcp.go` 中复用现有 spec 构建逻辑。对跨命名空间目标，不设置指向 KCP 的 ownerReference。跳过用户提供的三个保留键，从实际 KCP 生成以下值：

   | TCP annotation | 值 |
   |---|---|
   | `cpaas.io/source-kcp-namespace` | `KCP.metadata.namespace` |
   | `cpaas.io/source-kcp-name` | `KCP.metadata.name` |
   | `cpaas.io/source-kcp-uid` | `KCP.metadata.uid` |

3. 若 TCP 已存在，在更改任何字段前核对目标位置、三个来源值和控制器属主。来源缺失、不符或已有其他控制器时，返回冲突，令 `TenantControlPlaneCreated=False`，不写 TCP、不复制凭据。正在终止的 TCP 只等待。创建遇到 AlreadyExists 或更新遇到 Conflict 时重新读取并校验，不能复用上次计算的归属。
4. 租户命名空间不存在或正在终止时，报告 API 错误并退避重试，不回退到 `cpaas-system`。命名空间由部署流程预建。

### 5.3 事件与凭据

保留同命名空间 `Owns(TCP)`，新增跨命名空间 TCP watch。收到创建、更新或删除事件时，按来源 namespace/name 查 KCP，仅当 KCP UID、目标 namespace 和 TCP 名称全部匹配且为本地跨命名空间模式时入队。忽略缺失来源、旧 UID、错误位置和远端对象。更新事件检查新旧对象，确保来源被改坏时原 KCP 也能发现冲突。调谐时再次核对归属，不能把事件本身当成授权。

复用 `controllers/kamajicontrolplane_controller_resources.go`：读取 TCP status 所指向的 CA、admin kubeconfig Secret，来源为 `tcp.Namespace`，写入 `cluster.Namespace`。保留现有数据键转换和 kubeconfig 选择逻辑。源 Secret 尚未生成时重试，不记录凭据内容。

### 5.4 删除与故障恢复

在读取父 Cluster 和执行普通暂停判断之前，分派带专用 finalizer 且已进入删除状态的 KCP，避免父对象消失后无法回收。此路径不创建 TCP、不依赖内存中的事件记录，不改变同命名空间或 ECR 的删除流程。

使用 manager 的 APIReader 直接读取目标 TCP，避免用缓存中的 NotFound 提前释放 finalizer。

| 读取或删除结果 | 操作 |
|---|---|
| GET 返回 NotFound，包括从未成功创建 | 重新读取同 UID 的 KCP，以资源版本保护的更新仅移除专用 finalizer |
| 读取失败或无法解析目标 | 保留 finalizer，返回错误重试 |
| 来源缺失、UID 不同或位置不符 | 报告冲突，保留 finalizer，不执行 DELETE |
| 来源正确、尚未删除 | 使用 TCP 自身 UID 和 resourceVersion 作为 DELETE 前置条件，避免误删同名新对象或校验后归属被修改的对象；请求成功或 DELETE 返回 NotFound 后仍重新 GET 确认 |
| TCP 正在终止 | 保留 finalizer，定时重新入队；不删除 Kamaji 的 finalizer |
| DELETE 冲突、拒绝或超时 | 保留 finalizer，重新读取并判断，禁止无条件重删 |

正常等待按 5 秒重新入队，错误使用队列退避。provider 重启后根据 KCP 上的 finalizer 恢复。若出现同名异主对象，由管理员核查来源并处理冲突，provider 不自动修补归属。确认 TCP 消失前，部署流程必须保留 DataStore、etcd、TLS Secret 和租户命名空间，供 Kamaji 完成清理。

### 5.5 权限、交付与升级

- 在 TCP 的 kubebuilder RBAC 标记中补充 `delete`，同步 `config/rbac/role.yaml` 和发布清单。保留现有 TCP get/list/watch/create/update、Secret 读写和 KCP 更新权限，不授予 namespace 管理权限。确认 manager 的监听范围覆盖租户命名空间。
- 在 Kubernetes 1.36 的 ACP 安装清单中同时交付 VAP 与 Binding，核对渲染后 Binding 的 `policyName` 与策略名称一致。外部插件 chart 必须同步安装准入资源和 RBAC；只升级镜像不满足交付条件。旧版 Kubernetes 不支持该策略时不可启用跨命名空间模式。
- 升级前检查存量 KCP 是否曾携带该注解但仍在原命名空间运行。存在时暂停升级并核实，不能让新版本据此另建 TCP。先部署并验证策略、绑定和权限，再升级 provider，最后开放带注解的 KCP 创建。
- 回滚前先用新版本完成跨命名空间 KCP 的回收，确认没有专用 finalizer 或遗留 TCP。仍有运行中的跨命名空间实例时，不得直接切回旧 provider 或移除准入保护。

### 5.6 验收

| 层次 | 必须验证的结果 |
|---|---|
| 单元测试 | 覆盖目标选择表、保留键伪造、同名异主、旧 KCP UID、错误目标事件、凭据复制，以及原同命名空间与 ECR 路径 |
| 控制器测试 | finalizer 更新失败时无 TCP；首次创建和重复调谐幂等；同名异主对象内容不变；删除使用 TCP UID；父 Cluster 缺失、缓存未命中、重启、删除超时均不会提前释放 finalizer |
| 准入测试 | 在支持 VAP 的 API Server 上验证创建时指定合法租户目标成功；更新时改变有效目标（新增、替换、删除注解）、越界指定其他租户、与 ECR 混用均被拒绝；显式自身与缺省互换、扩缩容和 finalizer 更新通过 |
| 集群验收 | `cpaas-system` 保留 Cluster、KCP、CAPI 凭据；`demo` 内同名 TCP Ready，控制面 Deployment、Service 在该处；更新 KCP 副本后 TCP 同步，TCP 状态变化能回传 KCP |
| 回收验收 | 测试环境用临时 TCP finalizer 延迟删除，确认 KCP 保留专用 finalizer；重启 provider 后仍等待；解除测试阻塞后先观察 TCP NotFound，再确认 KCP 消失。单独验证同名异 UID 的 TCP 不被删除 |

## 6. 参考资料

- ACP 部署要求：`gitlab-ce.alauda.cn/ait/cluster-api-control-plane-provider-kamaji/docs/acp-hcp-poc/deploy-k8s-1.36.md:154`、`:522`、`:811`、`:829`、`:889`（2026-12-17 本地工作稿）。
- provider `c476f85`：`controllers/kamajicontrolplane_controller_tcp.go:34`、`:264`（目标与属主），`controllers/kamajicontrolplane_controller.go:87`、`:389`（父对象与监听），`controllers/kamajicontrolplane_finalizer.go:45`（远端回收）。
- 同一基线：`controllers/kamajicontrolplane_controller_resources.go:70`、`:135`（凭据），`pkg/externalclusterreference/name_generator.go:27`（远端命名），`config/rbac/role.yaml:91`（TCP 权限）。
- Kubernetes：[跨命名空间属主限制](https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/)、[ValidatingAdmissionPolicy](https://kubernetes.io/docs/reference/access-authn-authz/validating-admission-policy/)、[CRD 校验可见字段](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#validation-rules)。

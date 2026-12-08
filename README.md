> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 核磁液氦杜瓦罐多路召回与危运证照及蒸发限运联动 (`helium_dewar_recall`)

面向三甲与区域医院影像科 1.5T/3.0T 超导核磁（MRI）液氦补液调度场景的纯 Python 3.11 标准库检索与合规调度引擎。

## 核心能力

- **请求词法解析与单位换算 (`dewar_req_lexer`)**：识别容积（`L` / `m3` / `ml` / `gal`）、低温快速接头标准（`CGA-580` / `KF-25` / `KF-40` / `VCR-1/2`）、氦气纯度（`5N` / `5.5N` / `6N` / `ppm`），拦截空值哨兵与超限数值，保留医院编码前导零。
- **三路异构召回与秩融合 (`cryo_depot_recall`)**：结合库存倒排 BM25、绝热真空性能向量余弦相似度与区域冷站就近匹配，执行 Welford Z-Score 校准与 RRF 秩融合，避免单路高量纲分数垄断候选池。
- **危运证照半开窗与蒸发限运拦截 (`hazmat_permit_gate`)**：将多时区危化品运输证照统一归一至 UTC 执行严格半开区间 `[start, end)` 生效核验，检测同罐/同承运商证照时间重叠冲突，并对日蒸发率超标杜瓦罐签发禁发隔离单。
- **IPS 位置去偏与批不变性排序 (`boiloff_ips_ranker`)**：对历史曝光位次进行有界逆倾向加权纠偏，采用局部极值平移 LogSumExp 校准概率，推理期冻结参考统计量确保单条与含填充掩码批次输出严格一致。
- **急诊等级配额守恒分配 (`vessel_quota_alloc`)**：按医院急诊等级、储罐站亲和度与上限约束执行最大余额法分配，确保供氦罐数总和严格守恒。
- **策略换版乐观锁与失效广播 (`hazmat_policy_vault`)**：基于 SQLite WAL `BEGIN IMMEDIATE` 校验期望版本号拒绝陈旧覆盖，提交新规则后生成 `config_hash` 并广播失效下游模块缓存。
- **策略回滚可复现 (`service_bus`)**：`rollback_policy_update` 以单调递增版本回写历史规则并重建词法/召回服务，相同输入重跑的放行回执、配额与离线评测结果与原版一致。
- **供氦放行与隔离台账 (`helium_audit_ledger`)**：维护 SHA-256 哈希链审计台账，支持同目录写临时文件加 `fsync` 与 `os.replace` 原子导出 JSON。
- **供需缺口/时限驱动的补查与回执 (`service_bus`)**：先按初始候选截断执行门禁与排序，放行回执逐请求列出可用罐、拦截原因与缺口；仅当合规池不足以覆盖需求时，才按缺口与剩余时限扩展候选深度补查，前排被门禁筛除后由时限内查到的合规候补顶上。
- **双融合分值校准与分布外拦截 (`boiloff_ips_ranker`)**：RRF 与 Z-Blend 两族融合分值分别使用匹配尺度的参考统计量归一，避免量纲错配导致概率饱和；分布外（OOD）异常罐一律禁止放行并落隔离台账。

## 快速运行

```bash
# 运行全部 9 组单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行常规供氦调度演示
PYTHONPATH=src python3 -m helium_dewar_recall.cli demo

# 运行脏数据与退化异常隔离演示
PYTHONPATH=src python3 -m helium_dewar_recall.cli degraded

# 启动 HTTP 服务（默认端口 8000，Compose 映射 19410:8000）
PYTHONPATH=src python3 -m helium_dewar_recall.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口清单

| 方法 | 路径 | 用途 |
|---|---|---|
| `GET` | `/healthz` | 服务存活与当前生效策略版本检查 |
| `GET` | `/routes` | 返回完整路由表 |
| `POST` | `/api/lexer/parse` | 解析并归一化液氦杜瓦罐补液请求 |
| `POST` | `/api/recall/search` | 执行三路异构召回与 RRF 融合 |
| `POST` | `/api/gate/inspect` | 核验危运证照半开有效期与日蒸发率阈值 |
| `POST` | `/api/rank/ips` | 执行 IPS 去偏与批不变性 LogSumExp 排序 |
| `POST` | `/api/quota/allocate` | 执行医院急诊等级供氦罐数守恒分配 |
| `GET` | `/api/policy/active` | 查询当前生效危运策略与缓存版本 |
| `POST` | `/api/policy/publish` | 带乐观锁发布新危运策略并广播缓存失效 |
| `POST` | `/api/policy/rollback` | 带乐观锁回滚至历史策略版本并重配下游服务 |
| `GET` | `/api/ledger/entries` | 查询审计台账放行与隔离记录 |
| `POST` | `/api/ledger/export` | 原子导出台账 JSON 报告 |
| `POST` | `/api/eval/benchmark` | 执行离线 Recall@K / MRR / 拦截 F1 评测 |
| `POST` | `/api/pipeline/dispatch` | 执行完整多路召回、限运拦截、排序、配额与落账流程（`recheck_budget_seconds` 控制补查时限） |

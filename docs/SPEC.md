# 航空真空热处理炉档期索引系统 规格与数据契约 (`SPEC.md`)

## 1. 物理量纲与输入契约
| 字段 | 类型 | 单位 / 约束 | 异常拦截码 |
|---|---|---|---|
| `slot_id` | `str` | 非空唯一装炉档期编号，如 `VF04-20261206-01` | `MISSING_SLOT_ID` |
| `furnace_id` | `str` | 真空炉台编号，如 `VAC-04` | `MISSING_FURNACE_ID` |
| `delta_seq` | `int` | 严格 `>= 1` 单调增量序号 | `INVALID_DELTA_SEQ` |
| `hot_zone_temp_c` | `float` | 热区设定温度，`200.0 <= T <= 2200.0` (°C)，有限实数 | `OUT_OF_BAND_TEMP_C` |
| `ultimate_vacuum_pa` | `float` | 极限真空度，`0.0 < P <= 101325.0` (Pa)，有限实数 | `MALFORMED_VACUUM_PA` |
| `quench_gas` | `str` | 淬火介质，归一化后必属 `{N2, Ar, He}` | `UNSUPPORTED_QUENCH_GAS` |
| `alloy_code` | `str` | 合金牌号，经并查集等价类折叠至字典序规范名 | — |
| `process_route` | `str` | 热处理工艺路线，经等价类折叠至规范工艺码 | — |
| `start_utc` / `end_utc` | `str` | ISO-8601 UTC 时间戳，强制半开区间 `start_utc < end_utc` | `INVALID_TIME_WINDOW` |
| `leak_rate_pa_per_h` | `float` | 压升漏率，`>= 0.0` (Pa/h)，超阈值触发墓碑撤单 | `LEAK_RATE_EXCEEDED` |

## 2. 核心数学公式与数值容限
- **位图分桶映射**：
  - 温区带：`[200, 850)` → `TZ_LOW_650_850`，`[850, 1050)` → `TZ_MID_850_1050`，`[1050, 1250)` → `TZ_HIGH_1050_1250`，`[1250, 2200]` → `TZ_ULTRA_1250_1450`。
  - 真空度分级：`<= 1e-2 Pa` → `VAC_ULTRA_HIGH`，`<= 1e-1 Pa` → `VAC_HIGH`，`<= 1.0 Pa` → `VAC_MEDIUM`，`> 1.0 Pa` → `VAC_LOW`。
- **半开区间重叠判定**：给定档期 $A=[s_A, e_A)$ 与故障窗 $B=[s_B, e_B)$，重叠当且仅当 $s_A < e_B \land s_B < e_A$。
- **多路 RRF + IPS 融合**：
  $$\text{RRF}(d) = \sum_{r \in \{\text{hotzone}, \text{sparse}\}} \frac{w_r}{k_{\text{rrf}} + \text{rank}_r(d)} \cdot \frac{1}{p(\text{pos}_r(d))}$$
  其中 $k_{\text{rrf}} > 0$，$p(\text{pos}) = \max(p_{\min}, \text{pos}^{-\eta})$ 为曝光倾向度。正定标倍数缩放任一路原始分不改变排序。
- **Welford 单趟中心化归一化**：
  $$\mu_t = \mu_{t-1} + \frac{x_t - \mu_{t-1}}{t}, \quad M_{2,t} = M_{2,t-1} + (x_t - \mu_{t-1})(x_t - \mu_t), \quad \sigma = \sqrt{\max(0, M_{2,n}/n) + \epsilon}$$
  对含 $10^5$ 量级常偏置序列与 `Decimal` 50 位精度参考基线误差 `< 1e-6`；`batch=1` 与混合填充 `batch=8` 逐候选得分差 `< 1e-9`。
- **离线评测指标**：
  - `MRR`, `NDCG@k`, `Recall@k` 仅在 `relevant_ids` 非空查询上取均值；空相关集标为 `EMPTY_RELEVANT_SET`，空预测集标为 `EMPTY_PREDICTIONS`，全非相关命中标为 `ALL_NEGATIVE_BUCKET`。
- **交付窗口准入裁决**：
  - 严格覆盖：档期 $s=[s_0,s_1)$ 准入严格层当且仅当 $\text{band}(T_s)=\text{band}(T_q)\ \land\ w_{\text{start}}\le s_0\ \land\ s_1\le w_{\text{end}}$，其中 $w=[w_{\text{start}},w_{\text{end}})$ 为交付半开窗。
  - 交期风险分（饱和到 $[0,1]$）：$r_{\text{delivery}}=\mathrm{clip}\!\left(1-\dfrac{w_{\text{end}}-t_{\text{now}}}{w_{\text{end}}-w_{\text{start}}},0,1\right)$，分级边界 $0.25/0.5/0.75$ 对应 `LOW/MEDIUM/HIGH/CRITICAL`。
  - 工艺安全余量：$m_{\text{safety}}(s)=\mathrm{clip}\!\left(1-\dfrac{\text{leak\_rate}(s)}{\text{max\_leak\_rate}},0,1\right)$；加急放宽要求 $r_{\text{delivery}}\ge\tau_{\text{risk}}$（默认 0.45）且 $\max m_{\text{safety}}\ge m_{\min}$（默认 0.35），且放宽温区带距恒为 1。
  - 回执状态码：`STRICT_ADMITTED`、`RELAXED_ADMITTED`、`STRICT_EMPTY_REJECTED`（普通单）、`NO_SAFE_RELAXATION`（加急单未过裁决）、`NO_CANDIDATE_AVAILABLE`、`STALE_GENERATION_CONFLICT`。
  - 幂等键：`idempotency_key = SHA256(query_signature || config_hash)`；同世代重放返回同一 `receipt_id` 且 `replayed=true`，不新增审计台账条目。

## 3. 世代锁与审计哈希链契约
- SQLite `furnace_generations` 锁定行通过 `BEGIN IMMEDIATE` 校验 `expected_version == version_seq`，不匹配则返回 `STALE_GENERATION_CONFLICT`。
- `vac_publish_ledger` 每条记录计算 `entry_hash = SHA256(canonical_json(seq, prev_hash, event_type, config_hash, payload))`，并校验与前驱链头逐条串联一致。

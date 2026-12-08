# 航空真空热处理炉档期增量索引与漏率撤单回滚 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：纯 Python 3.11 标准库实现的真空淬火炉装炉档期增量索引、多路检索打分与压升率超标撤单回滚系统，依托 SQLite WAL 事务保障世代视图切换原子性。
- 目标场景：航空热处理排产员按合金牌号、炉温区、极限真空度及淬火介质检索可装炉档期，并在压升率漏率异常或工艺策略变更时快速撤单、回滚与核验凭证。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `furnace_delta_stream` | 档期增量流摄取、合金/工艺等价折叠与物理包线校验 | `CLI demo` / `POST /api/deltas/ingest` | `src/vacuum_furnace_index/furnace_delta_stream/service.py` | `tests/test_furnace_delta_stream.py` |
| `tempzone_bitmap_idx` | 炉温带/真空度/淬火气位图分段索引与原子段合并 | `TempZoneBitmapIndex.query_bands` | `src/vacuum_furnace_index/tempzone_bitmap_idx/service.py` | `tests/test_tempzone_bitmap_idx.py` |
| `leakrate_revoker` | 压升率超标墓碑撤单、UTC 半开窗隔离与快照恢复 | `POST /api/leakrate/revoke` | `src/vacuum_furnace_index/leakrate_revoker/service.py` | `tests/test_leakrate_revoker.py` |
| `quench_slot_search` | 热区倒排与稀疏工装/气体双路 RRF 融合及 IPS 纠偏 | `CLI search` / `POST /api/slots/search` | `src/vacuum_furnace_index/quench_slot_search/service.py` | `tests/test_quench_slot_search.py` |
| `delivery_admission_gate` | 交付窗口严格/放宽两级准入、加急零召回裁决与幂等世代回执 | `CLI admit` / `POST /api/slots/admit` | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py`、`tests/test_admission_end_to_end.py` |
| `charge_fit_calibrator` | Welford 单趟方差归一化与批不变性适配度打分 | `ChargeFitCalibrator.score_batch` | `src/vacuum_furnace_index/charge_fit_calibrator/service.py` | `tests/test_charge_fit_calibrator.py` |
| `furnace_gen_vault` | SQLite WAL 乐观锁世代推进/回滚及 `config_hash` 广播失效 | `CLI epoch` / `POST /api/epoch/transition` | `src/vacuum_furnace_index/furnace_gen_vault/service.py` | `tests/test_furnace_gen_vault.py` |
| `vac_publish_ledger` | SHA-256 哈希链审计台账与原子 `fsync+replace` 导出 | `GET /api/ledger` / `POST /api/ledger/export` | `src/vacuum_furnace_index/vac_publish_ledger/service.py` | `tests/test_vac_publish_ledger.py` |
| `furnace_search_eval` | 离线 MRR / NDCG@k / Recall@k 评测与安全空集分桶 | `CLI eval` / `POST /api/eval/run` | `src/vacuum_furnace_index/furnace_search_eval/service.py` | `tests/test_furnace_search_eval.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 合金与工艺多别名乱序输入 | 首见代表元策略导致合集随输入顺序分裂 | 基于并查集与字典序最小代表元规则折叠等价类 | `src/vacuum_furnace_index/furnace_delta_stream/service.py` | `tests/test_furnace_delta_stream.py::TestFurnaceDeltaStream::test_alias_folding_order_independent` |
| 相邻装炉周期端点紧贴压升故障窗 | 闭区间判定误撤前后紧邻的无故障档期 | 统一归一 UTC 并采用半开区间 `[start, end)` 判交 | `src/vacuum_furnace_index/leakrate_revoker/service.py` | `tests/test_leakrate_revoker.py::TestLeakRateRevoker::test_half_open_adjacent_charge_cycles_preserved` |
| 并发推进或回滚携带陈旧版本号 | 后写无条件覆盖导致已发布或已撤单世代回退 | WAL `BEGIN IMMEDIATE` 事务校验 `version_seq` 拒收旧版本 | `src/vacuum_furnace_index/gen_wal_store.py` | `tests/test_furnace_gen_vault.py::TestFurnaceGenVault::test_stale_version_rejected_by_optimistic_lock` |
| 遥测特征大常数偏移与零方差常量列 | 朴素二阶矩相减出现负方差开方 `NaN` 或除零 | 单趟 Welford 在线累计并把 `eps` 置于开方内部 | `src/vacuum_furnace_index/charge_fit_calibrator/service.py` | `tests/test_charge_fit_calibrator.py::TestChargeFitCalibrator::test_welford_large_offset_and_zero_variance` |
| 混合长度候选动态补齐批推理 | 补齐位污染有效候选均值方差导致单批与多批不一致 | 严格剔除 `is_pad` 占位后按请求样本独立归约 | `src/vacuum_furnace_index/charge_fit_calibrator/service.py` | `tests/test_charge_fit_calibrator.py::TestChargeFitCalibrator::test_batch_1_matches_padded_batch_8` |
| 热区倒排分与稀疏工装分尺度悬殊 | 原始分直接相加在放大某路千倍后完全垄断排序 | 采用纯秩倒数融合 RRF 并叠加 IPS 暴露位置纠偏 | `src/vacuum_furnace_index/quench_slot_search/service.py` | `tests/test_quench_slot_search.py::TestQuenchSlotSearch::test_rrf_invariant_under_1000x_scaling` |
| 工艺包线收严后跨温区或时段不覆盖的档期混入严格候选 | 严格候选被放宽槽位污染，装炉工艺越界 | 严格层强制同温区且档期半开窗完全落入交付窗，跨温区/未覆盖槽位只可进入相邻温区放宽池 | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py::TestAdmissionGate::test_strict_tier_excludes_cross_band_and_uncovered_slots` |
| 严格候选为空时加急单条件过严零召回 | 急单被直接拒识导致交付脱期，或无条件放宽牺牲工艺安全 | 仅加急单在交期风险达阈值且最优相邻温区候选工艺安全余量达标时放宽；普通单永不放宽并给出结构化拒识码 | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py::TestAdmissionGate::test_urgent_order_relaxes_to_adjacent_band_when_strict_empty` |
| 放宽候选落在漏率撤单范围仍进入回执 | 压升超标槽位被重新放行装炉 | 墓碑撤单与基线漏率阈值双重过滤，放宽池仅保留安全余量内候选，全部落入撤单范围时返回 `RELAXED_POOL_WITHIN_LEAK_REVOCATION_RANGE` | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py::TestAdmissionGate::test_relaxed_candidate_in_leak_revocation_range_never_on_receipt` |
| 并发检索撞上撤单晚到、切版或回滚 | 旧世代候选与回执被当作当前结果采用 | 回执绑定 `config_hash`，准入时校验活跃世代，不匹配返回 `STALE_GENERATION_CONFLICT` 且不落回执；世代切换广播清空回执注册表 | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py::TestAdmissionGate::test_stale_generation_conflict_files_no_receipt` |
| 同一查询重复或并发执行 | 重复回执污染审计台账、幂等性被破坏 | 以查询签名+世代哈希派生幂等键，注册表加锁去重；重放返回带 `replayed` 标记的同一回执，台账仅追加一次 | `src/vacuum_furnace_index/delivery_admission_gate/service.py` | `tests/test_delivery_admission_gate.py::TestAdmissionGate::test_concurrent_identical_admissions_share_single_receipt` |
| 世代切换或策略更改后缓存陈旧 | 下游索引检索与台账摘要仍返回已撤单槽位 | 重算 `config_hash` 并校验 DAG 无环后广播失效三路缓存 | `src/vacuum_furnace_index/furnace_gen_vault/service.py` | `tests/test_furnace_gen_vault.py::TestFurnaceGenVault::test_generation_change_broadcasts_invalidation` |
| 离线评估遇到空相关集或全负样本桶 | 除以零崩溃或准确率虚高掩盖零召回问题 | 独立分桶计数 `EMPTY_RELEVANT_SET` 等状态并安全归零 | `src/vacuum_furnace_index/furnace_search_eval/service.py` | `tests/test_furnace_search_eval.py::TestFurnaceSearchEval::test_empty_relevant_empty_pred_and_all_negative_buckets` |

## 4. 核心一致性与工程不变式
- **世代单调与原子传播**：SQLite WAL 锁表保证 `version_seq` 严格单调递增；每次世代推进、漏率撤单或回滚均绑定新 `config_hash`，并同步失效位图索引、检索器、准入回执注册表及审计台账缓存。
- **准入回执幂等与世代绑定**：准入回执以 `idempotency_key = 哈希(查询签名, config_hash)` 去重，同一世代内重复或并发执行只产生一份回执（重放返回 `replayed=true` 的同一回执，审计链仅追加一次）；世代切换或回滚后注册表清空，旧 `config_hash` 的候选与回执不再被采用，冲突请求返回 `STALE_GENERATION_CONFLICT` 且不落回执。
- **两级准入确定性裁决**：严格层仅接受同温区且档期完全被交付半开窗覆盖的候选；严格为空时，加急单须同时满足交期风险阈值与工艺安全余量下限方可放宽至相邻温区（带距恒为 1），普通单一律拒识；落在漏率撤单范围（墓碑或基线超阈值）的放宽候选不得进入回执。
- **确定性与可复核重放**：等价类归并、位图段压缩、RRF 秩次并列打破及批不变性打分全部采用确定性排序键，同一输入序列在任意乱序下均产生一致世代快照与 SHA-256 链尾摘要。
- **退化与不可写路径兜底**：当 SQLite WAL 文件路径或 JSON 导出路径被阻塞文件占据时，自动转入内存存储与内存导出视图，返回显式降级状态码而非中断进程。

## 5. 当前范围与运行边界
- 仅使用 Python 3.11 标准库在离线与容器化环境下独立运行，不依赖第三方数值库或外部数据库。
- 已知非目标范围：不包含真空炉 PLC 现场硬件通讯协议及三维传热有限元仿真。

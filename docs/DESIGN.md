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
| 世代切换或策略更改后缓存陈旧 | 下游索引检索与台账摘要仍返回已撤单槽位 | 重算 `config_hash` 并校验 DAG 无环后广播失效三路缓存 | `src/vacuum_furnace_index/furnace_gen_vault/service.py` | `tests/test_furnace_gen_vault.py::TestFurnaceGenVault::test_generation_change_broadcasts_invalidation` |
| 离线评估遇到空相关集或全负样本桶 | 除以零崩溃或准确率虚高掩盖零召回问题 | 独立分桶计数 `EMPTY_RELEVANT_SET` 等状态并安全归零 | `src/vacuum_furnace_index/furnace_search_eval/service.py` | `tests/test_furnace_search_eval.py::TestFurnaceSearchEval::test_empty_relevant_empty_pred_and_all_negative_buckets` |

## 4. 核心一致性与工程不变式
- **世代单调与原子传播**：SQLite WAL 锁表保证 `version_seq` 严格单调递增；每次世代推进、漏率撤单或回滚均绑定新 `config_hash`，并同步失效位图索引、检索器及审计台账缓存。
- **确定性与可复核重放**：等价类归并、位图段压缩、RRF 秩次并列打破及批不变性打分全部采用确定性排序键，同一输入序列在任意乱序下均产生一致世代快照与 SHA-256 链尾摘要。
- **退化与不可写路径兜底**：当 SQLite WAL 文件路径或 JSON 导出路径被阻塞文件占据时，自动转入内存存储与内存导出视图，返回显式降级状态码而非中断进程。

## 5. 当前范围与运行边界
- 仅使用 Python 3.11 标准库在离线与容器化环境下独立运行，不依赖第三方数值库或外部数据库。
- 已知非目标范围：不包含真空炉 PLC 现场硬件通讯协议及三维传热有限元仿真。

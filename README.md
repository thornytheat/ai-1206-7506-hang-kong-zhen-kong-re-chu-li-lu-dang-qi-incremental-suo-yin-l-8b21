> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 航空真空热处理炉档期增量索引与漏率撤单回滚引擎 (`vacuum_furnace_index`)

面向航空热处理排产场景的纯 Python 3.11 标准库后端服务与离线算法引擎。系统围绕真空淬火炉装炉档期增量流、温区/真空度位图倒排段、压升率超标撤单回滚、多路 RRF 检索、批不变性 Welford 适配打分、SQLite WAL 世代锁及哈希链审计凭证构建。

## 核心子系统

- `furnace_delta_stream`：装炉档期增量摄取、金属牌号/工艺等价类归并（输入顺序无关）、异常真空度（Pa）与炉温（°C）拦截。
- `tempzone_bitmap_idx`：按热区温度带、真空度等级与淬火介质（N2/Ar/He）构建位图倒排段，支持 `config_hash` 绑定缓存与原子合并。
- `leakrate_revoker`：压升率（Pa/h）超标事件墓碑撤单、UTC 半开 `[start, end)` 时间窗隔离及故障误报快照回滚。
- `quench_slot_search`：融合热区倒排匹配与稀疏工装/合金匹配的多路召回，基于 RRF 秩融合与 IPS 位置纠偏输出稳定排序。
- `charge_fit_calibrator`：Welford 单趟中心化归一化（耐受 `1e5` 大偏移与零方差常量特征），保证 `batch=1` 与混长补齐 `batch=8` 输出完全一致。
- `furnace_gen_vault`：基于 SQLite WAL `BEGIN IMMEDIATE` 乐观版本锁执行世代推进与回滚，联动更新 `config_hash` 并广播失效下游缓存。
- `vac_publish_ledger`：SHA-256 哈希链审计日志与 `fsync` + `os.replace` 原子 JSON 导出（含阻塞路径内存降级）。
- `furnace_search_eval`：离线检索指标（MRR、NDCG@k、Recall@k）评估，安全分桶统计空相关集、空预测集与全负样本桶。

## 快速运行

### 运行单元测试（零第三方依赖）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### CLI 子命令

```bash
PYTHONPATH=src python3 -m vacuum_furnace_index.cli demo
PYTHONPATH=src python3 -m vacuum_furnace_index.cli degraded
PYTHONPATH=src python3 -m vacuum_furnace_index.cli search --alloy "Inconel 718" --temp-c 980 --vacuum-pa 0.05 --gas N2
PYTHONPATH=src python3 -m vacuum_furnace_index.cli epoch --action status
PYTHONPATH=src python3 -m vacuum_furnace_index.cli eval --input sample_data/eval_queries_dirty.json
```

### 启动 HTTP JSON API（端口 `20006`）

```bash
docker compose up --build -d
curl -s http://127.0.0.1:20006/healthz
curl -s http://127.0.0.1:20006/routes
```

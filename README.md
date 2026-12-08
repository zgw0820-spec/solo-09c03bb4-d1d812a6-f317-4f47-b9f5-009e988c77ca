# 仪表倍率 WAL 核查服务

维修组发现仪表倍率被改错、之后又改了回来。本服务接收**检查点（checkpoint）后的
SQLite 主库备份**和**随后一轮未做检查点的 WAL**，按仪表号还原每一次**已提交**
倍率变动所在的 WAL 提交帧号，以及变动前后的值；WAL 损坏或截断时只采信从头连续
有效的完整提交，并标出最后核实的提交帧。

## 工作原理（为什么不直接用 SQLite 打开）

SQLite 只能看到“主库 + 当前 WAL”合并后的最新状态，无法回答“第 N 个提交时倍率是
多少”。因此本服务自行解析二进制 WAL 与 b-tree 页：

1. `app/wal.py` —— 纯二进制 WAL 解析器：
   - 校验 32 字节 WAL 头（magic、页大小、salt、头校验和）；
   - 按帧累加校验和（正确处理 magic `0x377f0682/0683` 与校验和字序的对应关系：
     `0682` 配小端累加、`0683` 配大端累加），逐帧核对 salt 与累积校验和；
   - `db_size_after_commit != 0` 的帧判定为**提交帧**；
   - 遇到第一个无效字节即停止：文件在帧中途结束判为 `truncated`，完整帧校验
     失败判为 `corrupted`，只保留此前连续有效的帧。
2. `app/btree.py` —— 不重放 WAL 的页级读取：
   - `PageStore` 以 WAL 覆盖层（同页号取最新有效帧）+ 对备份文件的随机读取提供
     页面，**全程只读、不复制整库、不触发检查点/恢复**；
   - 手工解码表 b-tree（内部页/叶子页、varint、记录序列类型、溢出页链）；
   - `HistoryAnalyzer` 逐帧应用覆盖层，在每个提交边界重读目标行，只在该行“存在
     性”或倍率发生变化时输出一条记录，因此同一事务内反复改值只比较提交前后状态。
3. `app/storage.py` —— 上传原件落盘后不再改动；备份仅通过
   `mode=ro&immutable=1` 的 URI 读取，旁边不会生成 `-wal/-shm`。
4. `app/main.py` —— FastAPI 接口。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/datasets` | multipart 上传 `backup`（必填）与 `wal`（可空） |
| `GET`  | `/api/datasets` | 列出数据集 |
| `GET`  | `/api/datasets/{id}` | 数据集元信息 |
| `GET`  | `/api/datasets/{id}/history?meter_no=M-1001` | 倍率变动历史 |

`history` 响应关键字段：

- `baseline`：备份视角下该仪表的初始状态（不存在为 `null`）；
- `changes[]`：`commit_frame`（WAL 提交帧号）、`old_state/new_state`
  （`present`/`missing`，增删时缺记录的一侧为 `missing`）、`old/new`
  （缺侧为 `null`，存在时含 `multiplier`）；
- `commit_frames`：有效 WAL 中全部提交帧号；
- `wal`：`intact`、`error_kind`（`truncated`/`corrupted`）、`error_detail`、
  `last_verified_commit_frame`、`frames_verified`、`total_frames_in_file` 等。

表名与列名可通过 `table`、`meter_column`、`multiplier_column` 查询参数覆盖，
默认 `meter` / `meter_no` / `multiplier`。

## 用 Docker Compose 启动

```bash
# 仅启动 API（监听 http://localhost:8000，文档见 /docs）
docker compose up --build -d api

# 端到端演示：生成夹具并依次调用 API（倍率改回 + WAL 尾段损坏/截断）
docker compose --profile demo up --build
```

演示任务会在 `./data/demo/` 下生成：

- `main.db`：检查点后的主库备份（原始件）；
- `incoming.wal`：完整有效 WAL，末尾带一帧未提交帧；
- `incoming.truncated.wal`：最后一个提交之后的尾帧被中途截断；
- `incoming.corrupt.wal`：尾帧页体被翻转一个字节，校验和失败。

不使用 Docker 时（本机已有 Python 3.11）：

```bash
pip install -r requirements.txt
python -m scripts.generate_demo --out ./data/demo
uvicorn app.main:app --host 0.0.0.0 --port 8000
python -m scripts.run_demo --base-url http://127.0.0.1:8000 --fixture-dir ./data/demo
```

## 演示场景

仪表 `M-1001` 基线倍率为 1.0：

1. 提交帧 1：`1.0 → 100.0`（错误倍率）；
2. 提交帧 2：`100.0 → 1.0`（改回）；
3. 仅改动其它仪表的提交、以及同一事务内 `1→7→1` 的两次写入，都不产生记录；
4. `M-3003` 删除：末条 `new_state=missing`、`new=null`；
   `M-4004` 插入：首条 `old_state=missing`、`old=null`；
5. 未提交的 `999.0` 帧被忽略；截断/损坏时结果只覆盖到最后核实的提交帧。

## 测试

```bash
pip install -r requirements.txt
pytest -q
```

覆盖：WAL 头/帧校验和与两种 magic 字序、salt 不匹配、截断、校验和损坏、
逐提交历史、同事务折叠、增删缺侧标记、未提交帧忽略、备份原件不被修改、
溢出页记录、多页 b-tree（根分裂/行迁移）以及完整 HTTP 链路，共 32 个用例。

## 边界与取舍

- 仅支持 32 位 WAL 校验和（legacy 16 位校验和 magic 会明确报错）。
- 解析在首个无效帧处停止，不尝试跳过坏帧，避免把不连续状态当作事实。
- 分析在每个提交帧重读一次目标行；一轮 WAL 的提交数量有限，无需为加速而
  复制整库或维护复杂的脏页集合。

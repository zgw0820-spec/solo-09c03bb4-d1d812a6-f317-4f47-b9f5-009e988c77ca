# 仪表倍率 WAL 核查服务

维修组发现仪表倍率被改错、之后又改了回来。本服务接收**检查点（checkpoint）后的
SQLite 主库备份**和**随后一轮未做检查点的 WAL**，按仪表号还原每一次**已提交**
倍率变动所在的 WAL 提交帧号，以及变动前后的值；WAL 损坏或截断时只采信从头连续
有效的完整提交，并标出最后核实的提交帧。

此外，针对"某笔提交把 WAL 撑大了"的排查需求，服务提供**提交写量诊断**：传入
提交帧号，按页面在该提交**前后**的归属（表/索引）分组，报告该事务写入的 WAL
字节数，并列出事务内易主的页面（例如被其它 b-tree 复用的索引页）。

## 工作原理（为什么不直接用 SQLite 打开）

SQLite 只能看到"主库 + 当前 WAL"合并后的最新状态，无法回答"第 N 个提交时倍率是
多少"。因此本服务自行解析二进制 WAL 与 b-tree 页：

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
   - `HistoryAnalyzer` 逐帧应用覆盖层，在每个提交边界重读目标行，只在该行"存在
     性"或倍率发生变化时输出一条记录，因此同一事务内反复改值只比较提交前后状态。
3. `app/ownership.py` —— 页面归属扫描器：
   - 从 sqlite_master（根页为第 1 页的表 b-tree，含 100 字节库头偏移）读出全部
     表/索引根页，按页类型分派遍历表/索引 b-tree，连溢出页链一并归属；
   - 第 1 页头里的 freelist  trunk/leaf 链记为无归属（`free`），超出库大小的页
     记为 `unallocated`，文件内但不可达的页记为 `untracked`；
   - 只扫描已提交状态（备份本身，或覆盖层推进到某个提交边界），结构自洽。
4. `app/report.py` —— 事务写量报告：
   - 事务范围 = 上一提交帧之后到本提交帧的全部帧；每帧按 `24 字节帧头 + 页大小`
     计入，同一页被多帧写也逐帧累计；
   - 在事务起点前与提交点各做一次归属扫描，按（提交前归属 → 提交后归属）分组
     汇总字节数，归属变化的页单独列出页号与两侧名称。
5. `app/storage.py` —— 上传原件落盘后不再改动；备份仅通过
   `mode=ro&immutable=1` 的 URI 读取，旁边不会生成 `-wal/-shm`。
6. `app/main.py` —— FastAPI 接口。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/datasets` | multipart 上传 `backup`（必填）与 `wal`（可空） |
| `GET`  | `/api/datasets` | 列出数据集 |
| `GET`  | `/api/datasets/{id}` | 数据集元信息 |
| `GET`  | `/api/datasets/{id}/history?meter_no=M-1001` | 倍率变动历史 |
| `GET`  | `/api/datasets/{id}/commits/{n}/write-report` | 提交帧 `n` 所在事务的写量诊断 |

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

`write-report` 响应关键字段：

- `transaction`：该提交所在事务的帧范围 `first_frame..last_frame` 与帧数；
- `frame_bytes`：每帧计入字节数（`frame_header_bytes` 24 + `page_size`）；
- `total_wal_bytes`：事务总写量 = 帧数 × `frame_bytes`；
- `groups[]`：按 `owner_before → owner_after` 分组，各组 `frame_count`、
  `wal_bytes` 与逐页明细（`pages[]`，同页多帧时 `frame_count > 1`），
  按写量降序；归属为 `{"kind": "table"|"index", "name": ...}`，无归属侧为
  `{"kind": "none", "detail": "free"|"unallocated"|"untracked"}`；
- `ownership_changes[]`：事务内易主的页：页号 + 两侧归属 + 帧数/字节数；
- `wal`：与 `history` 相同的 WAL 状态块。

只接受从头连续校验通过的提交帧：非提交帧、超出有效前缀的帧号都返回 400 并
提示最后核实的提交帧；坏尾之前的有效提交照常可查。

## 用 Docker Compose 启动

```bash
# 仅启动 API（监听 http://localhost:8000，文档见 /docs）
docker compose up --build -d api

# 端到端演示：生成夹具并依次调用 API（倍率改回 + WAL 尾段损坏/截断
# + 索引页复用提交写量诊断 + 坏尾前后的诊断请求）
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
5. 设备台账大提交（删除 250 台 + 插入 250 台，单事务）：WAL 写量集中在
   `device` 表，且有空闲索引页被其它 b-tree 复用；
6. 未提交的 `999.0` 帧被忽略；截断/损坏时结果只覆盖到最后核实的提交帧。

可试跑的诊断请求（`docker compose --profile demo up --build` 会自动执行；
手动跑时先上传 `./data/demo` 下的夹具拿到 `dataset_id`）：

```bash
# 索引页复用：设备台账大提交的写量诊断（提交帧号见 data/demo/expected.json
# 的 write_report_demo.index_page_reuse_commit_frame，演示库为 23）
curl -s http://localhost:8000/api/datasets/$DS/commits/23/write-report | jq .

# WAL 坏尾：有效前缀内的最后提交照常可查（坏尾数据集）
curl -s http://localhost:8000/api/datasets/$DS_CORRUPT/commits/23/write-report | jq .

# 坏尾之后的帧号被拒绝（HTTP 400，提示最后核实的提交帧）
curl -s http://localhost:8000/api/datasets/$DS_CORRUPT/commits/24/write-report | jq .
```

## 测试

```bash
pip install -r requirements.txt
pytest -q
```

覆盖：WAL 头/帧校验和与两种 magic 字序、salt 不匹配、截断、校验和损坏、
逐提交历史、同事务折叠、增删缺侧标记、未提交帧忽略、备份原件不被修改、
溢出页记录、多页 b-tree（根分裂/行迁移）、提交写量诊断（分组字节守恒、
同页多帧逐帧计、索引页复用翻转、free/unallocated 无归属标记、非提交帧与
坏尾后帧号拒绝、诊断后无临时文件残留）以及完整 HTTP 链路，共 49 个用例。

## 边界与取舍

- 仅支持 32 位 WAL 校验和（legacy 16 位校验和 magic 会明确报错）。
- 解析在首个无效帧处停止，不尝试跳过坏帧，避免把不连续状态当作事实。
- 分析在每个提交帧重读一次目标行；一轮 WAL 的提交数量有限，无需为加速而
  复制整库或维护复杂的脏页集合。
- 写量诊断通过只读覆盖层在事务起点/提交点各扫描一次归属，**不复制整库**
  （满足"单次检查最多一份整库临时副本"的上限——实际用量为零），主库备份与
  WAL 原件保持字节不变，也不会留下临时文件。
- 归属扫描只覆盖从根页可达的 b-tree 页与溢出页；auto-vacuum 的指针映射页等
  不可达页标为 `untracked`，不会错记到任何表/索引名下。

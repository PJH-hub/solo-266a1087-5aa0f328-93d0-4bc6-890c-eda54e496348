# GSB 备份按块恢复 API

异地备份恢复场景下的按块恢复服务：值班员通过 FastAPI 接口按「恢复点 + 块序号」取数据，
近端（本地中继存储）缺块、长度或 SHA-256 校验失败时才回源异地，
所有请求共用一份可配置的出网额度。

## 结构

```
app/            恢复 API（FastAPI）
  config.py     环境变量配置（清单、近端目录、异地地址、额度）
  budget.py     共享出网额度账本（预留/结算/归还，整块才可回源）
  store.py      近端校验、异地流式回源、按 (恢复点, 块) 单飞去重
  errors.py     错误码 → HTTP 状态映射
  main.py       路由与启动校验
offsite/        本地 HTTP 异地源（同样的按块协议，可注入断流/坏块故障）
common/         清单模型与路径安全工具
data/           样例：manifest.json + local/（近端）+ origin/（异地）
scripts/        make_sample_data.py 造样例，dev_up.py 本地起两个服务
tests/          单元 + 真实 HTTP 集成测试
docker-compose.yml
```

## 启动

```bash
docker compose up --build
```

- 恢复 API：<http://127.0.0.1:8000>
- 异地源只在 compose 内网暴露（`http://origin:9000`），不发布到宿主机。
- `data/` 以只读方式挂进两个容器。

不用 Docker 时：

```bash
pip install -r requirements-dev.txt
python scripts/make_sample_data.py --root data   # 已提交样例时可不跑
python scripts/dev_up.py                          # API :8000，异地源 :9000
```

样例数据里恢复点 `rp-daily-2026-11-29` 故意缺块 2、5，块 3 近端内容被改坏，
因此这三个块会走异地源；其余块直接由近端交付。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/restore-points` | 恢复点列表 |
| GET | `/restore-points/{rp}` | 恢复点详情（每块的 index/length/sha256/file） |
| GET | `/restore-points/{rp}/blocks/{index}` | 取一块原始字节 |
| GET | `/budget` | 当前额度：limit / used / reserved / remaining |
| GET | `/healthz` | 存活检查 |

块响应为 `application/octet-stream`，附带头：

- `X-Block-Source: near|origin`
- `X-Block-Sha256`、`X-Restore-Point`、`X-Block-Index`
- `X-Budget-Remaining-Bytes`：本次响应后剩余额度

错误统一为 `{"error": {"code": ..., "message": ..., ...}}`：

| 状态 | code | 含义 |
| --- | --- | --- |
| 404 | `restore_point_not_found` / `block_not_found` | 清单里没有该恢复点/块 |
| 507 | `origin_budget_exhausted` | 余额不足一整块，拒绝新回源 |
| 502 | `origin_truncated` / `origin_length_mismatch` / `origin_checksum_mismatch` / `origin_unavailable` | 异地数据不可信或不可达，拒绝交付该块 |
| 504 | `origin_timeout` | 异地超时 |

## 关键语义

**近端优先，校验后才用。** 近端块必须长度与 SHA-256 都和清单一致；缺块、读失败、
长度不符、摘要不符都会回源。清单同时是恢复点/块序号的唯一白名单，用户输入不会直接拼进文件路径。

**额度按字节计，整块预留。** 所有请求共用一份额度（`GSB_ORIGIN_BUDGET_BYTES`）。
回源前必须一次性预留整块字节数，余额不足一整块直接 507，不会先读一点再失败；
近端读取不经过额度，额度耗尽时照常可读。并发请求同一块时只回源一次，
因此只扣一次额度。

**失败照扣已读正文，未用额度归还。**
- 异地断流/超时：按实际读到的字节数计费，剩余预留归还。
- 长度超限：只计费清单长度内的字节，剩余归还。
- 摘要不符：完整读到的一块全部计费（正文确实已出网），但不交付给客户端。
- 请求被取消：先结算再向上抛，额度不会泄漏。

**同一异地块并发只回源一次，首个请求断开不影响其余。**
去重窗口按“请求进入接口到近端检查结束”计算，而不只是回源正在跑的那一瞬：
请求一进入就登记对本报块的兴趣，再读近端。近端缺块/校验失败时，
它共享这期间遇到的第一次同块回源结果——**即使该回源已经结算**：
成功交付同一块，失败返回同一错误，出网额度只结算一次。
近端校验通过则直接返回近端块，不必等任何回源。
只有在回源结算**之后**才进入接口的请求不属于该窗口，近端不可用时按原额度规则
开始或加入新回源（额度不足时照常 507），即便旧请求仍在检查近端。
单飞任务由服务自己持有（不是请求任务），使用 `asyncio.shield` 等待，
所以发起请求的客户端断开会只放弃自己的等待，回源继续跑完，其余等待者仍拿到结果；
失败的共享任务同样把错误交给所有等待者，不会退化成每人重试一次。

**近端是只读的。** 从异地取到的块只交付、不写回近端目录，避免把恢复介质改脏；
需要预热近端请在恢复窗口之外单独做。

## 配置

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GSB_MANIFEST_PATH` | `/data/manifest.json` | 清单路径 |
| `GSB_NEAR_ROOT` | `/data/local` | 近端根目录（API） |
| `GSB_ORIGIN_ROOT` | `/data/origin` | 异地根目录（origin 服务） |
| `GSB_ORIGIN_BASE_URL` | `http://127.0.0.1:9000` | API 回源地址 |
| `GSB_ORIGIN_BUDGET_BYTES` | `4194304` | 本轮共享出网额度（字节） |
| `GSB_ORIGIN_TIMEOUT_SECONDS` | `30` | 异地请求超时 |
| `GSB_ORIGIN_ALLOW_FAULTS` | `0` | 异地源是否接受 `?fault=truncate` / `?fault=corrupt` |
| `GSB_ORIGIN_FAULT` | 空 | 异地源对**所有**块请求注入故障：`corrupt` 或 `truncate:<字节数>` |
| `GSB_ORIGIN_RATE_BYTES_PER_SEC` | `0` | 异地限速（0 = 不限） |

额度保存在进程内存，**只支持单 worker**（compose 已固定 `--workers 1`）。
横向扩容需要把账本换成共享存储（如 Redis），当前实现刻意不假装支持。

## 测试

```bash
python -m pytest -q
```

覆盖：清单解析与路径逃逸、额度账本、近端缺块/坏长度/坏摘要回源、
整块额度门槛和中途余额不足、近端在额度耗尽时仍可读、异地断流/坏块计费与归还、
同块并发只回源一次、近端检查跨过已结算回源时共享其结果/错误、近端命中不等回源、
结算后才进入的请求按额度规则新起回源、发起请求断开后其余等待者仍成功、共享失败传播、
compose/镜像配置。集成测试会起真实 uvicorn 服务，因此断连、流中断都是真的走 TCP。

## 故障演练

异地源支持两种故障注入：按请求的查询参数（需 `GSB_ORIGIN_ALLOW_FAULTS=1`），
以及适用于所有块请求的环境变量 `GSB_ORIGIN_FAULT`（恢复 API 不会透传查询参数，
所以经 API 演练时用它）。

```yaml
# docker-compose.yml, origin 服务
environment:
  GSB_ORIGIN_ALLOW_FAULTS: "1"
  # 经恢复 API 演练断流：所有块只发送前 1000 字节
  GSB_ORIGIN_FAULT: "truncate:1000"
  # 或者演练坏块：最后一个字节被翻转，SHA-256 必然不符
  # GSB_ORIGIN_FAULT: "corrupt"
```

```bash
# 直接对异地源验证故障数据（直接访问时也可以走查询参数）
curl -sS "http://localhost:9000/restore-points/rp-daily-2026-11-29/blocks/2?fault=truncate&cut_after=1000"
curl -sS "http://localhost:9000/restore-points/rp-daily-2026-11-29/blocks/2?fault=corrupt"
# 经恢复 API 演练：预期 502，且 /budget 显示只扣了实际读到的字节
curl -sS -D - "http://127.0.0.1:8000/restore-points/rp-daily-2026-11-29/blocks/2"
curl -sS http://127.0.0.1:8000/budget
```

`tests/test_budget_api.py` 用同样的环境级故障注入了覆盖断流、坏块的计费与归还。

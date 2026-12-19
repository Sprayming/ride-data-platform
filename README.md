# 电商数据中台

把散落在 9 张运营 Excel 报表里的经营数据，加工成**口径统一、可复算、可追溯**的数据资产，供 NL2SQL 问数、AI Agent 和看板共同消费。

解决的不是「把数据导进去」，而是「同一个指标在不同报表里为什么对不上」——GMV 在 A 表含取消单、在 B 表不含；核销率有的按 GMV 比例、有的按订单数比例。这类分歧不靠口头约定消化，而是收敛成配置里的分子分母。

## 核心能力

| 能力 | 实现 |
|---|---|
| 四层数仓 | ODS 原样落库 → DWD 清洗收敛 → DWS 主题聚合 → ADS 宽表服务 |
| 指标口径治理 | `conf/metrics.json` 注册 46 个指标，公式、粒度、责任人、版本全部可查 |
| 幂等重跑 | 按日期分区覆盖写，任意日期重跑任意次数结果一致 |
| 质量门禁 | 真实链路 36 条规则码，block / warn 分级，阻断即停下游 |
| 数据血缘 | `meta_lineage_edge` 登记上游表 → 下游表与加工说明 |
| 指标服务层 | FastAPI 只读 ADS 与元数据表，下游拿不到原始表 |

## 架构

```
数据生产方                数据中台                         数据消费方
                     ┌────────────────────────────┐
运营 Excel 9 张表 ──▶ │ ODS ──▶ DWD ──▶ DWS ──▶ ADS │ ──▶ 指标 API (8090)
                     │                            │ ──▶ ecom-nl2sql-java
                     │ 贯穿：质量门禁 · 血缘 ·     │ ──▶ AI Agent
                     │       水位 · 指标注册表      │ ──▶ 质量看板
                     └────────────────────────────┘
```

## 数据分层

| 层 | 表数 | 职责 | 代表表 |
|---|---|---|---|
| ODS | 12 | 原样落库 + 装载批次，不做去重/清洗 | `ods_fin_completion`、`ods_coupon_day`、`ods_goods_order` |
| DWD | 12 | 收敛清洗、补维度、枚举校验 | `dwd_fin_completion`、`dwd_goods_order`、`dwd_card_refund` |
| DWS | 12 | 按城市 × 日聚合，不写口径解释 | `dws_fin_city_day`、`dws_goods_city_day` |
| ADS | 10 | 指标宽表，直接服务查询 | `ads_city_day`、`ads_goods_city_day`、`ads_mall_category_day` |
| meta | 5 | 跑批、水位、质量结果、血缘、指标定义 | `meta_metric_def`、`meta_job_run`、`meta_dq_result` |

**ADS 为什么用宽表而不是长表**：长表（指标一行一条）扩展性更好，但 NL2SQL 生成 SQL 时要先 pivot，模型很容易写错。宽表牺牲扩展性换查询稳定性——问数侧只需 `SELECT gmv FROM ads_city_day WHERE ...`。这是服务层优先的取舍。

## 指标注册表

一个指标一条定义，写清分子分母、方向、维度与责任人：

```json
{
  "id": "completed_orders",
  "name": "完单量",
  "subject": "city_day",
  "agg": "sum",
  "column": "completed_orders",
  "unit": "单",
  "groups": ["day", "month", "city", "brand"],
  "formula": "SUM(completed_orders)",
  "definition": "完成订单数，取自「完单数据源.单量」；同品牌同城同日多批次时求和",
  "owner": "data-platform",
  "version": 2
}
```

46 个指标覆盖 9 个主题：`city_day`、`bill_day`、`order_day`（含应答后取消率）、`buyer_day`（权益卡买家）、`marketing_day`、`revenue_day`、`goods_day`（实物商品与运费）、`mall_day`（品类占比）、`refund_day`（权益卡退款）。改口径 = 升版本 + 记变更原因，不直接改公式。

商品目录共 **107 个 SKU**：虚拟权益 4 个（免佣卡、飞涨卡、周卡、月卡）+ 实物 103 个（清洁养护、车内用品、电子电器、安全应急、轮胎轮毂、维修保养六类汽车周边）。卡券分天里 1.3 万个按城市/批次生成的商品 id 会按规则归并到 4 个虚拟 SKU，见 `conf/product_category.json`。

## 快速开始

需要 Python 3.11+ 与一份运营「日常数据看板」xlsx（数据文件不入库）。

```bash
python -m venv .venv && source .venv/bin/activate
pip install fastapi uvicorn openpyxl pymysql pydantic

# 1. 建表 + 登记血缘
python -m pipeline.real.run init

# 2. Excel → ODS（默认找 data/raw/*.xlsx，其次 ~/Downloads 下的看板文件）
python -m pipeline.real.run ingest --excel /path/to/2026版日常数据看板.xlsx

# 3. DWD → DWS → ADS，逐日加工并过质量门禁
python -m pipeline.real.run build

# 4. 商城实物订单 + 权益卡退款申请（江浙沪包邮 / 核销后不可退）
python -m pipeline.real.run gen-goods

# 5. 三层对账
python -m pipeline.real.run reconcile
```

## 常用命令

真实数据链路（`pipeline/real`）：

| 命令 | 作用 |
|---|---|
| `python -m pipeline.real.run init` | 建表并登记血缘 |
| `python -m pipeline.real.run ingest --sheet fin` | 只刷新某一张源表 |
| `python -m pipeline.real.run ingest --dry-run` | 只解析预览，不写库 |
| `python -m pipeline.real.run build --dt 2026-09-01` | 单日重跑 |
| `python -m pipeline.real.run build --start 2026-09-01 --end 2026-09-30` | 区间重跑 |
| `python -m pipeline.real.run quality --dt 2026-09-01` | 查质量规则汇总 |
| `python -m pipeline.real.run reconcile` | ODS/DWS/ADS 三层对账 |
| `python -m pipeline.real.run lineage` | 登记并查看血缘 |
| `python -m pipeline.real.run stats` | 各层行数与日期范围 |
| `python -m pipeline.real.run gen-driver` | 生成司机日事实（考核表模板 + 城市日校准） |
| `python -m pipeline.real.run gen-goods` | 生成商城实物订单与权益卡退款申请，并回填 DWD/DWS/ADS |

合成数据链路（`pipeline.run` / `datagen`）保留作回归夹具，含故意注入的脏数据用于验证门禁。

## 指标服务 API

```bash
uvicorn api.main:app --host 127.0.0.1 --port 8090
# 文档 http://127.0.0.1:8090/docs
```

| 接口 | 说明 |
|---|---|
| `GET /health` | 各 ADS 表行数与日期范围 |
| `GET /metrics/catalog` | 指标注册表 |
| `GET /metrics?metric=gmv&start=2026-09-01&end=2026-09-30&group_by=city` | 指标查询 |
| `GET /dq/report` / `GET /dq/detail` | 质量汇总 / 失败明细下钻 |
| `GET /lineage?table=ads_city_day` | 血缘 |
| `GET /pipeline/status` / `GET /pipeline/watermark` | 跑批状态与水位 |
| `POST /ingest/upload` | Excel 上传 → ODS（dry_run 预检 / staging 原子切换 / 自动备份） |
| `POST /ingest/landing` | JSON 推送 → 合成链路 ODS（按 dt 覆盖） |
| `GET /ingest/backups` / `POST /ingest/restore` | 入库备份与回滚 |
| `POST /agent/chat` | 自然语言取数/运维问答（只读工具 + trace） |
| `GET /agent/quality-brief` | 质量值班巡检：简报 + 归因 + 处置建议 |

`/ingest/upload` 走的是「先写 staging → 校验 → 整批原子切换 → 切换前备份」的路径，0 行覆盖默认拒绝，行数波动超 50% 会告警。

## 看板与 Agent

```bash
python dashboard/render_dashboard.py            # → dashboard/reports/index.html
python -m agent.run "最近数据质量怎么样"          # CLI 取数/运维问答
```

看板是零依赖静态 HTML，入口是「清洗链路能不能跑通」，核心是「数据质量敢不敢用」，指标查询留给下游 BI。

`/agent/quality-brief` 会落一份 HTML 报告到 `dashboard/reports/quality_brief_*.html`，包含异常归因与处置建议。

## 商城前端

「驰行商城」是数据中台的演示前台：虚拟权益（免佣卡 / 飞涨卡 / 周卡 / 月卡）与 103 个实物 SKU 同屏售卖，运费按下单省份实时试算，售后问题直接转给 `../ecom-after-sale-agent` 的客服 Agent。

```bash
# 1. 先启动售后客服 Agent（另一个项目，默认监听 8000）
cd ../ecom-after-sale-agent && ./start-mac.sh

# 2. 再启动指标服务，商城挂在同一进程
uvicorn api.main:app --host 127.0.0.1 --port 8090
# 商城页 http://127.0.0.1:8090/mall   接口文档 http://127.0.0.1:8090/docs
```

客服地址默认 `http://127.0.0.1:8000`，可用 `MALL_AGENT_BASE` 覆盖。**Agent 未启动不影响逛店下单**，只是右下角「在线客服」会提示客服暂不可用（`/api/mall/chat` 返回 503 与友好文案）。

| 接口 | 说明 |
|---|---|
| `GET /api/mall/config` | 品牌配置、包邮省 / 偏远省、运费费率摘要、SKU 数、省份列表、客服是否可用 |
| `GET /api/mall/products?category=&q=&limit=60` | 商品列表：`category` 支持 `all`/`virtual`/`physical`/六大类名/子类名，实物按累计销量降序 |
| `GET /api/mall/freight?province=&weight_g=&qty=1` | 运费试算，返回运费区 `zone` 与运费 `fee` |
| `POST /api/mall/orders` | 下单：价格与重量以服务端 `dim_product` 为准，只收实物 SKU（权益卡返回 400） |
| `GET /api/mall/orders/{order_id}` | 查单 |
| `POST /api/mall/chat` | 转发买家问题到售后 Agent，服务端补 `runtime_role=buyer` 等运行时字段 |

- 前端是 `mall/` 下的静态三件套（`index.html` / `styles.css` / `app.js`），零构建、无外部 CDN，离线可用。
- 订单落 `data/mall_orders.json`（`data/` 已被忽略），不写入 ODS：商城前端是演示入口，不参与中台指标口径。
- 运费按「收货省份 + 购物车总重」计算：江浙沪包邮、偏远地区首重 18 元续重 8 元/kg，规则改 `conf/freight_rule.json` 即生效。

## MySQL 部署

项目主库为 MySQL 8.4，SQLite 作为零依赖回退：

```bash
docker compose -f docker-compose.mysql.yml up -d
export RIDE_DB_URL='mysql://root:ride123456@127.0.0.1:3306/ecom_platform'
python -m pipeline.real.run init
python scripts/migrate_sqlite_to_mysql.py      # 可选：整库搬迁
python -m pipeline.real.run stats
```

- 跑批、对账、运力事实生成走同一个 `RIDE_DB_URL`，不设置时回退 SQLite。
- `pipeline/mysql_compat.py` 负责占位符转换、SQLite DDL → MySQL DDL、行对象同时支持下标与列名。
- 容器首次初始化时通过 `scripts/mysql-init.sql` 建只读账号 `nl2sql_ro`（仅 SELECT），供问数服务连库。

## 下游对接

`scripts/sync_ads.py` 把真实 ADS 映射成 `ecom-nl2sql-java` 需要的三张宽表并同步：

```bash
python scripts/sync_ads.py                      # 同步到 ecom-nl2sql-java/data/ecom_platform.db
python scripts/sync_ads.py --target /path/x.db
RIDE_DB_URL=mysql://... python scripts/sync_ads.py --mysql
```

| 问数指标 | 真实口径 |
|---|---|
| 成交额 / 订单量 / 客单价 | `ads_city_day` 的出行侧 GMV、完单量 |
| 取消率 | 应答后（运力方 + 乘客）取消量 /（完单量 + 取消量） |
| 购卡人数 / 核销人数 / 核销率 | 卡券分天的购卡人数、核销人数，核销率 = 核销人数 / 购卡人数 |
| 购卡用户数 | 权益卡买家明细（源 sheet「卡券司机明细」）的去重买家，只覆盖购卡用户 |

## 数据验证

| 校验 | 结果 |
|---|---|
| ADS ↔ ODS 逐日（完单、GMV） | 69 天全部一致，差异 0 |
| 券 / 运力 / 漏斗 / 分时 / 权益卡买家 / 营销 / 卖卡 DWS ↔ ODS | 69 天全部一致 |
| 账单 DWS ↔ ODS 逐日 | 284 天全部一致 |
| 司机日事实 × 城市真实总量 | 1,872 个城市日，单量 / GMV / 抽成 0 差异 |
| MySQL 迁移 | 2,116,468 行，284 个日期全量重跑，对账与 SQLite 逐项一致 |
| 幂等 | 重复 ingest + build，行数与指标不变 |

源表里几处口径陷阱（`当日完单` 疑似司机人数、`卡券分天.城市当日GMV` 需用 MAX 聚合、`是否增量单` 是两个并列类别）已在 `DESIGN.md` 第十节逐条记录并给出验证方法。

## 能力边界

- 只做 T+1 批处理，**没有实时链路**（无 Flink / Kafka）。
- 调度是手写的最小 DAG + 拓扑排序，**不是 Airflow / dbt**。
- 接口级鉴权，**没有细粒度行级权限**。
- 司机日事实用 `司机考核数据源.xlsx` 作分布模板按真实城市日校准，标记为 `synthetic_anchor` / `synthetic_fill`，不代表真实个体行为。
- 「卖卡收入」是付费卡视角，与「卡券分天」的券核销视角属不同人群，金额不可相加，只并列展示。

## 目录结构

```
ecom-data-platform/
├── pipeline/
│   ├── real/              # 真实链路：Excel → ODS → DWD → DWS → ADS
│   │   ├── source.py      # Excel 读取：表名归一化、按下标取值、表头漂移校验
│   │   ├── ingest.py      # 装载：staging 校验 + 原子切换 + 备份
│   │   ├── etl.py         # 分层加工
│   │   ├── dq.py          # 质量规则与对账
│   │   └── run.py         # CLI 入口
│   ├── db.py              # 连接、建表、跑批记录
│   ├── mysql_compat.py    # SQLite / MySQL 兼容层
│   ├── etl_*.py           # 合成链路四层加工
│   ├── registry.py        # 指标注册表读写与校验
│   └── scheduler.py       # 最小 DAG 调度 + 血缘登记
├── conf/metrics.json      # 32 个指标定义
├── api/
│   ├── main.py            # 指标服务（FastAPI）
│   └── mall.py            # 司机商城接口（商品 / 运费 / 下单 / 客服转发）
├── mall/                  # 商城静态前端（index.html / styles.css / app.js，零依赖）
├── agent/                 # 取数/运维 Agent 与质量巡检
├── dashboard/             # 零依赖看板生成器
├── datagen/               # 合成数据生成器（含脏数据注入）
├── scripts/               # MySQL 迁移、ADS 同步、初始化 SQL
└── DESIGN.md              # 完整设计方案
```

设计与取舍理由见 [DESIGN.md](DESIGN.md)。

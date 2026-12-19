# 电商数据中台 · 设计方案

> 定位：把「业务库里的原始数据」加工成「口径统一、可复用、可追溯的数据资产」，供 NL2SQL 问数、业务看板、AI Agent 共同消费。

---

## 一、目标与边界

### 要做
1. 四层数仓：ODS → DWD → DWS → ADS，每层职责清晰、可单独重跑。
2. **指标口径注册表**：一个指标一个定义，公式、口径、责任人、版本全部可查。
3. **幂等重跑**：任意日期重跑任意次数，结果完全一致。
4. **数据质量门禁**：脏数据进不了下游，问题可定位到规则和行。
5. **数据血缘**：任意一张表能查到「从哪来、经过什么加工、被谁用」。
6. **指标服务层**：对外只暴露指标 API，不让下游直连原始表。

### 不做（第一版）
- 不做实时链路（Flink/Kafka），全部 T+1 批处理。
- 不做多租户和细粒度行级权限，只做接口级鉴权。
- 不引入 Airflow/dbt，先手写最小调度器把幂等和依赖跑通，再谈演进。
- 不做机器学习特征平台。

---

## 二、整体架构

```
┌─────────────┐     ┌──────────────────────────────────────────────┐     ┌─────────────┐
│  数据生产方   │     │                 数据中台                       │     │  数据消费方   │
│             │     │                                              │     │             │
│ 订单系统模拟  │────▶│ ODS  ──▶ DWD  ──▶ DWS  ──▶ ADS               │────▶│ 指标 API     │
│ 运力系统模拟  │     │ 原始层   明细层    汇总层   应用层              │     │ NL2SQL 问数  │
│ 券系统模拟    │     │                                              │     │ AI Agent    │
│ 埋点事件模拟  │     │ 贯穿：质量门禁 · 血缘 · 水位 · 指标注册表         │     │ 看板        │
└─────────────┘     └──────────────────────────────────────────────┘     └─────────────┘
```

数据流一句话：
**原始事件 → 清洗成订单明细 → 按主题汇总 → 落成指标宽表 → 只通过指标 API 对外服务。**

---

## 三、技术栈

| 选型 | 选择 | 理由 |
|---|---|---|
| 语言 | Python 3.11+ | 数据工程生态顺，和电商中台其他服务同栈 |
| 存储 | MySQL 8.4（项目主库）/ SQLite（本地演示与单测） | MySQL 提供标准关系型部署、并发与远程访问；SQLite 保留为零依赖回退 |
| 调度 | 自研最小调度（DAG + 拓扑排序） | 先证明幂等与依赖，避免一上来堆框架 |
| 配置 | YAML + 环境变量 | 表配置、质量规则、指标定义都走配置 |
| 测试 | pytest | 每层加工函数单测 + 全链路对账测试 |
| 服务 | FastAPI | 和 driver 项目一致，自带 OpenAPI 文档 |

目录结构：

```
ecom-data-platform/
├── DESIGN.md
├── datagen/
│   └── generate.py            # 合成数据生成器（含脏数据注入）
├── pipeline/                  # 加工管线（原 platform，改名避免与标准库冲突）
│   ├── db.py                  # 连接、建表、跑批记录
│   ├── etl_ods.py             # ODS 装载（分区幂等）
│   ├── etl_dwd.py             # 去重 + 补维度 + 派生标记
│   ├── etl_dws.py             # 城市 / 司机 / 券 三个主题汇总
│   ├── etl_ads.py             # 指标宽表
│   ├── scheduler.py           # 最小 DAG 调度 + 血缘登记
│   └── run.py                 # CLI 入口
├── data/                      # 落地文件 + SQLite（.gitignore）
└── .venv/
```

后续里程碑会补充：`pipeline/dq.py`（质量门禁）、`pipeline/registry.py` + `conf/metrics.json`（指标注册表）、`api/main.py`（指标服务）、`tests/`。

### 3.1 数据库部署（MySQL）

项目主库为 MySQL 8.4，用 Docker Compose 启动：

```bash
docker compose -f docker-compose.mysql.yml up -d
export RIDE_DB_URL='mysql://root:ride123456@127.0.0.1:3306/ecom_platform'
python -m pipeline.real.run init          # 建表
python scripts/migrate_sqlite_to_mysql.py # 可选：把现有 SQLite 数据整库搬过来
python -m pipeline.real.run stats
```

- 跑批、对账、运力事实生成全部走同一个 `RIDE_DB_URL`；不设置时回退 SQLite。
- SQL 层兼容通过 `pipeline/mysql_compat.py`：占位符转换、SQLite DDL→MySQL DDL、行对象同时支持下标与列名。
- Agent 事实服务用 `DRIVER_FACT_DB_URL` 指向 MySQL，未设置时读取 SQLite 文件。
- 当前 MySQL 已迁移 2,116,468 行，284 个日期全量重跑通过，对账 0 差异。
- 问数服务 `ecom-nl2sql-java` 也已切 MySQL：使用只读账号 `nl2sql_ro`（仅 SELECT），
  三张适配宽表通过 `python scripts/sync_ads.py --mysql` 同步；SQL 编译层用 `SUBSTR` 替代 `strftime`，同时兼容 MySQL 与 SQLite 单测。

---

## 四、数据分层与表设计

### 4.1 ODS 原始层（只增不改，不做任何业务加工）

| 表 | 主键 | 说明 |
|---|---|---|
| `ods_order` | order_id | 订单原始记录：城市、司机、乘客、券、金额、状态、创建/完成时间、取消原因 |
| `ods_driver` | driver_id | 司机档案：城市、司机等级、注册时间、在职状态 |
| `ods_coupon` | coupon_id | 券实例：券类型、面额、发放时间、核销时间、关联订单 |
| `ods_event` | event_id | 埋点事件：曝光/接单/完单/取消/退款，带 order_id 与时间戳 |
| `ods_city` | city_id | 城市维表：城市名、大区 |

ODS 只做一件事：**原样落库 + 记录装载批次**。不做去重、不改字段、不补维度。

### 4.2 DWD 明细层（清洗、去重、补维度）

| 表 | 主键 | 说明 |
|---|---|---|
| `dwd_order_detail` | order_id | 订单明细宽表：补城市名、司机等级、券类型；派生 `is_completed / is_cancelled / is_refunded` 布尔位；统一时间口径 |
| `dwd_coupon_usage` | coupon_id | 券使用明细：是否核销、核销订单、核销城市、券类型、面额 |
| `dwd_driver_dim` | driver_id | 司机维表（SCD1 覆盖）：等级、城市、状态 |

DWD 关键规则：
- 同一 `order_id` 多条，保留 `updated_at` 最新一条（去重）。
- `order_status` 只允许枚举值：`completed / cancelled / refunded / created`，其余进质量拦截。
- 补维度：`driver_id → driver_level`，`city_id → city_name`，`coupon_id → coupon_type`。
- 派生标记位，把"业务状态判断"固化在 DWD，避免下游各写各的。

### 4.3 DWS 汇总层（按主题聚合）

| 表 | 粒度 | 主要字段 |
|---|---|---|
| `dws_city_day` | 城市 × 日 | 完成单数、取消单数、退款单数、成交额、活跃司机数、券发放数、券核销数 |
| `dws_driver_day` | 司机 × 日 | 完成单数、成交额、在线时长、接单率 |
| `dws_coupon_day` | 券类型 × 日 | 发放张数、核销张数、面额总额、核销面额 |

DWS 只做聚合，不写业务口径解释——口径统一放在 ADS + 指标注册表。

### 4.4 ADS 应用层（指标宽表，直接服务查询）

| 表 | 粒度 | 说明 |
|---|---|---|
| `ads_city_day_metric` | 城市 × 日 | 8 个指标平铺成列，NL2SQL 直接查 |
| `ads_driver_day_metric` | 司机 × 日 | 司机维度指标 |
| `ads_coupon_day_metric` | 券类型 × 日 | 券维度指标 |

**为什么 ADS 用宽表而不是长表（指标一行一条）**：NL2SQL 生成 SQL 时，宽表只需要 `SELECT gmv FROM ads_city_day_metric WHERE ...`，长表要 pivot，模型容易写错。宽表牺牲扩展性换查询稳定性，符合"服务层优先"的原则。

### 4.5 元数据层（中台的"大脑"）

| 表 | 作用 |
|---|---|
| `meta_metric_def` | 指标口径注册表：metric_id、名称、主题、对应列名、公式、口径说明、粒度、责任人、版本、状态 |
| `meta_job_run` | 每次跑批记录：job_id、层、表、日期区间、run_type（full/incr/backfill）、状态、进出条数、耗时、run_key |
| `meta_watermark` | 增量水位：源表、已处理到的最大时间/日期 |
| `meta_dq_result` | 质量检查结果：规则、严重级别、是否通过、实际值、阈值、样本行 |
| `meta_lineage_edge` | 血缘边：上游表 → 下游表、所属 job、加工说明 |

---

## 五、指标口径清单

> 本节是合成链路的第一版 8 个指标（保留作回归用例）。真实业务数据接入后，指标注册表已升级到 `conf/metrics.json` v2.2，共 46 个指标，覆盖城市日、账单、订单漏斗（含应答后取消率）、权益卡买家、营销、卖卡收入、实物商品、商城品类、权益卡退款九个主题，口径见第十节与第十点五节。

| metric_id | 名称 | 公式 | 口径要点 |
|---|---|---|---|
| `gmv` | 成交额 | Σ 完成订单实付金额 | 不含取消单、不含退款单 |
| `order_count` | 完成订单数 | COUNT(完成单) | 状态 = completed |
| `avg_order_amount` | 客单价 | gmv / order_count | 分母为 0 返回 NULL，不返回 0 |
| `cancel_rate` | 取消率 | 取消单 / (完成单 + 取消单) | **退款单不计入分子也不计入分母** |
| `active_drivers` | 活跃司机数 | COUNT(DISTINCT driver_id WHERE 完成单 > 0) | 仅统计当日有完成单的司机 |
| `coupon_issued` | 券发放数 | COUNT(发放) | 按发放时间归属日期 |
| `coupon_used` | 券核销数 | COUNT(核销) | 按核销时间归属日期 |
| `redemption_rate` | 核销率 | coupon_used / coupon_issued | 分母为 0 返回 NULL |

每个指标在 `metrics.yaml` 里必须写全：`metric_id / name / subject / column / formula / grain / definition / owner / version / effective_from`。
**对外只认 `metric_id`，不允许口头口径。** 改口径 = 改版本 + 记变更原因，不能直接改公式。

---

## 六、ETL 设计

### 6.1 跑批模型
```
ods → dwd → dws → ads
```
每一层一个 job，job 依赖上游 job，按拓扑排序调度。

### 6.2 幂等策略（核心）
- **分区覆盖写**：每个 job 处理一个 `dt` 分区，先 `DELETE FROM 目标表 WHERE dt = ?`，再整批插入，同一事务提交。
- **run_key 唯一约束**：`meta_job_run(job_id, dt, run_type)` 建唯一索引，重复触发直接跳过或报"已存在"。
- **纯函数式加工**：加工逻辑只依赖输入分区数据，不读当前时间、不读随机数。
- **一致性校验**：重跑后用 `COUNT(*) + SUM(金额)` 的哈希和上次比对，不一致直接报警。

### 6.3 增量与迟到数据
- 源表按 `updated_at` 取水位之后的增量，水位存 `meta_watermark`。
- 允许 **T+2 迟到窗口**：每次跑 `dt` 时，同时回刷 `dt-1`、`dt-2`，保证迟到数据被修正。
- 历史修正用 `run_type=backfill` 显式跑指定区间。

### 6.4 调度失败处理
- 单 job 失败 → 标记 `failed` + 记录异常 → 下游 job 不执行（避免脏数据扩散）。
- 重试上限 3 次，指数退避。
- 失败可单点重跑：`python -m platform.run --job dws_city_day --dt 2026-11-01 --mode backfill`。

---

## 七、数据质量门禁

| 规则码 | 规则 | 级别 | 说明 |
|---|---|---|---|
| `PK_UNIQUE` | 主键唯一 | block | 违规则阻断下游 |
| `AMOUNT_NON_NEG` | 金额非负 | block | 出现负金额直接拦 |
| `AMOUNT_RELATION` | 实付 ≤ 订单金额 | block | 防止算错优惠 |
| `STATUS_ENUM` | 状态在枚举内 | block | 未知状态说明上游变更 |
| `COMPLETED_HAS_FINISH` | 完成单必须有完成时间 | block | 逻辑一致性 |
| `CANCEL_NO_PAY` | 取消单实付 = 0 | block | 取消不该产生成交 |
| `FK_EXISTS` | 司机/城市/券在维表存在 | warn | 缺失维度先告警，不阻断 |
| `ROW_COUNT_SHIFT` | 行数相对 7 日均值波动 ±20% | warn | 防上游漏数/重复灌数 |
| `RECONCILE` | 明细汇总 = ADS 指标 | block | 对账，防加工错误 |

质量结果落 `meta_dq_result`，`block` 级别失败 → 该分区标记不可用 → 下游不跑 → 告警。

---

## 八、指标服务层 API

| 接口 | 说明 |
|---|---|
| `GET /metrics/catalog` | 返回指标注册表（id、名称、口径、公式、粒度） |
| `GET /metrics?metric=gmv&start=2026-11-01&end=2026-11-30&group_by=city` | 查指标，支持 city / driver_level / coupon_type / day / month 分组 |
| `GET /dq/report?dt=2026-11-01` | 查当天质量报告 |
| `GET /lineage?table=ads_city_day_metric` | 查血缘 |
| `GET /jobs?dt=2026-11-01` | 查跑批状态 |

服务层只读 ADS 和元数据表，**不直连 ODS/DWD**。下游（NL2SQL、Agent）拿不到原始表，口径不会被绕过。

对接方式：
- `ecom-nl2sql-java`：把 `ads_city_day_metric` / `ads_driver_day_metric` / `ads_coupon_day_metric` 注册进 `semantic-model.json`，指标定义直接引用 `meta_metric_def`。
- `ecom-after-sale-agent`：通过 `GET /metrics` 取数，替代硬编码 SQL。

---

## 九、合成数据生成方案（仅用于单测）

目标：**数据量够、脏数据可控**，让质量门禁有东西可拦，面试验收有说服力。

### 规模
| 维度 | 取值 |
|---|---|
| 时间范围 | 2026-09-01 ~ 2026-11-30（92 天） |
| 城市 | 8 个（北京、上海、广州、深圳、杭州、成都、武汉、西安） |
| 司机 | 500 人，等级分 3 档 |
| 订单 | 约 20 万单 |
| 券 | 约 5 万张，4 种券类型 |

### 业务规则（让数据"像真的"）
- 早晚高峰单量高，周末单量高，节假日（国庆）有明显峰值。
- 城市规模不同：一线城市单量约为二三线的 3~5 倍。
- 司机等级影响接单量和客单价。
- 取消率约 8%~12%，退款率约 2%~3%。
- 券有有效期，过期未核销。

### 故意注入的脏数据（用于验证门禁）
| 脏数据类型 | 数量 | 期望被哪条规则拦下 |
|---|---|---|
| 重复订单（同 order_id 不同内容） | 0.5% | `PK_UNIQUE` |
| 负金额订单 | 50 条 | `AMOUNT_NON_NEG` |
| 实付 > 订单金额 | 50 条 | `AMOUNT_RELATION` |
| 状态乱码（`unknow`、`NULL`） | 30 条 | `STATUS_ENUM` |
| 完成单缺完成时间 | 30 条 | `COMPLETED_HAS_FINISH` |
| 取消单却有实付金额 | 30 条 | `CANCEL_NO_PAY` |
| 司机 id 在维表不存在 | 100 条 | `FK_EXISTS` |
| 券重复核销（同券核销两次） | 20 条 | `PK_UNIQUE`（券明细） |

---

## 十、真实业务数据接入（主链路）

合成数据只保留为单测夹具；主链路改为读取运营真实看板：`2026版日常数据看板（8910月）.xlsx`。

### 已接入的九张源表

| Excel sheet | 行数 | 粒度 | 落表 |
|---|---|---|---|
| 完单数据源 | 56,040 | 品牌×城市×日（可多批次） | `ods_fin_completion` → `dws_fin_city_day` → `ads_city_day` |
| 卡券分天 | 30,413 | 品牌×城市×商品×日 | `ods_coupon_day` → `dws_coupon_city_day` |
| 运力 | 148,754 | 品牌×城市×供应商×日 | `ods_capacity` → `dws_capacity_city_day` |
| 账单对账 | 19,733 | 品牌×城市×日（含增量单/非增量单） | `ods_bill_recon` → `dws_bill_city_day` → `ads_bill_city_day` |
| 订单 | 14,549 | 品牌×城市×渠道×日 | `ods_order_funnel` → `dws_order_city_day` → `ads_order_funnel_day` |
| 分时数据源 | 70,720 | 品牌×城市×小时×日 | `ods_hourly` → `dws_hourly_city_day` |
| 卡券司机明细（源 sheet） | 153,478 | 品牌×城市×买家×商品×日 | `ods_coupon_buyer` → `dws_coupon_buyer_day` → `ads_coupon_buyer_day` |
| 营销数据源 | 18,549 | 品牌×城市×活动×日 | `ods_marketing` → `dws_marketing_city_day` → `ads_marketing_city_day` |
| 卖卡收入 | 11,370 | 品牌×城市×商品×日（可多批次） | `ods_card_revenue` → `dws_card_revenue_city_day` → `ads_card_revenue_city_day` |

合计 52.3 万行。完单/券/运力/订单/分时/权益卡买家/营销/卖卡覆盖 2026-08-01 ~ 2026-10-08（69 天），账单对账覆盖 2026-01-01 ~ 2026-10-11（284 天），共 33 个城市、4 个品牌、6,294 名购卡买家、5,334 个营销活动。
账单超出 8~10 月的部分只有账单、没有完单源，DWD/DWS 允许单源缺失，对账按双方都有数据的月份比对。

**不落库的展示层**：「城市看板」（月经营看板）与「城市活动看板」（单城单品牌日粒度看板）是运营手工拼的展示页，不是源数据，只还原其公式，见本节末尾。

**卖卡收入的口径注意**：「卖卡收入」是付费卡视角（按售卡商品汇总收入、补贴、购卡/核销人），与「卡券分天」的券核销视角是不同人群，两边金额与核销单不可相加，也不做等价断言，只在 reconcile 里并列展示。
源表「卖卡亏损率」列无法用 (补贴−收入)/收入 复算（7,555 行仅 1 行吻合，且存在 1.0 封顶），因此**不照抄源列**，改为可复算的「卖卡净利率」= (收入−补贴)/收入。
表头存在重名列（购买人数/核销人数/商家券后售卡收入各两次），装载时按下标映射并做位置关键字校验，避免按名称取值丢列。

### 司机日事实（运力侧事实，合成校准，明确标记）

真实源表没有「司机 × 单量」粒度，但下载目录提供了 `司机考核数据源.xlsx`（2024-07 南昌，10 天，8,208 名司机）。
它与主链路城市/时间/司机 ID 都不重合，因此**不当作源表直接入库**，而是作为分布模板，按真实城市日重新校准：

- 生成的单量、GMV、客单价、平台抽成、总在线时长对齐 `dwd_fin_completion` / `dwd_capacity_day` 的真实城市日；
- 券买家使用 `ods_coupon_buyer` 的真实 `buyer_id`，券相关流水仍取该表；总收入按「单量 × 城市客单价」还原；
- 不足司机用稳定合成 ID 补齐，所有行标记 `data_source=synthetic_anchor / synthetic_fill`，不冒充源数据。

| 层 | 表 | 规模 |
|---|---|---|
| ODS | `ods_driver_assessment` | 269,454 行（29 城 × 69 天 × 日均 144 名司机） |
| DWD | `dwd_driver_assessment` | 269,454 行 |
| DWS | `dws_driver_assessment_city_day` | 1,872 个城市日 |
| ADS | `ads_driver_day` | 269,454 行，18,150 名司机 |

四个城市（大同/成都/承德/洛阳）在完单源里有效单量与 GMV 均为 0，因此没有生成司机事实。
生成命令：`python -m pipeline.real.run gen-driver`（可用 `--city/--start/--end` 局部重跑，自动跟进 DWD/DWS/ADS）。
校验：1,872 个城市日的单量、GMV、平台抽成与真实城市日 **0 差异**；4 个运力源缺在线时长的城市日跳过时长断言。
单司机分布、在线时长拆分、取消归因来自模板，属于合成形状，不能当作真实个体行为。

### 真实数据的口径坑

| 列 | 看起来是 | 实际是 | 怎么验证出来的 |
|---|---|---|---|
| 完单数据源.当日完单 | 当天完单量 | 约为完单量的 1/9，疑似完单司机人数 | 与同城同日「单量」「分时完单量」对比 |
| 完单数据源.单量 | 发单量 | **完单量** | 与分时数据源、订单表逐城完全一致 |
| 完单数据源.司机数 | 在线司机数 | 比运力表大一个数量级，疑似跨批次重复 | 与运力.在线司机数对比 |
| 卡券分天.城市当日GMV | 可加指标 | 商品维度重复值 | 同城同日多商品值相同，聚合必须用 MAX |
| 订单.乘客发单量 | 与完单同量级 | 月发单是完单的约 90 倍（成交率仅 1.1%） | 订单表与分时表逐月完全一致，属源系统口径 |
| 账单对账.是否增量单 | 过滤条件 | 是两个并列的订单类别，必须一起汇总 | 只看非增量单会少算约 43% |
| 卡券司机明细.司机等级 | 可分组维度 | 整列为空 | 改用「司机近30天tsh分层」做买家分层 |

结论：`完单量 = 单量`、`GMV = 司机当日GMV`、`平台抽成 = 司机GMV - 司机应收 = 总TR`；
`当日完单` 与 `司机数` 两列口径存疑，只原样保留在 ODS/DWD，不进入任何指标。
财务口径 GMV 用账单对账的乘客应收，与运营口径（出行侧 GMV）差异 0.4%~1.55%，可互相校验。

### 质量门禁（真实链路）

25 条规则，按 block / warn 分级：负数 GMV、抽成大于 GMV、账单负值、券/运力/权益卡买家/营销/卖卡收入负值、小时越界、司机日事实负值阻断；
同城同日多批次、核销人数大于购卡人数、客单价越界、"当日完单"口径异常、漏斗环节倒挂、营销奖励超过 GMV、卖卡净收入率异常、司机日零单有 GMV 只告警。
额外做三组交叉对账：「账单乘客应收 × 完单源 GMV」「权益卡买家明细（源 sheet 卡券司机明细）× 卡券分天」「卖卡收入 × 卡券分天（仅展示）」，以及各主题 DWS↔ODS 逐日。

### 验证结果

| 校验 | 结果 |
|---|---|
| ADS ↔ ODS 逐日（完单、GMV） | 69 天全部一致，差异 0 |
| 券 / 运力 / 漏斗 / 分时 / 权益卡买家 / 营销 / 卖卡 DWS ↔ ODS 逐日 | 69 天全部一致 |
| 账单 DWS ↔ ODS 逐日 | 284 天全部一致 |
| 权益卡买家明细（源 sheet 卡券司机明细）× 卡券分天（核销订单） | 69 天全部一致 |
| 卖卡收入 × 卡券分天（金额、核销单） | 口径不同，仅并列展示，不做等价断言 |
| 账单乘客应收 × 完单源 GMV（逐月） | 8 月差 0.40%，9 月差 1.55%，10 月差 0.01% |
| 司机日事实 × 城市真实总量 | 1,872 个城市日，单量/GMV/抽成 0 差异 |
| MySQL 迁移 | 2,116,468 行；284 个日期全量重跑；对账与 SQLite 逐项一致 |
| 幂等 | 重复 ingest + build，行数与指标不变 |

### 看板指标还原（不落库）

两张看板都是运营拼的展示页，行是指标、列是日期/月份，列语义还不统一：**金额列是区间合计，人数/单量/时长列是日均**。
公式已用源表逐项反推并验证，实现指标时按下列口径即可，不需要把看板本身入仓。

**城市看板（月 × 品牌 × 城市）**

| 看板列 | 真实口径 | 验证 |
|---|---|---|
| TR | 平台抽成率 = 总TR / 司机GMV | 与完单源逐城一致 |
| 月完单 | **日均完单**（×当月天数才是月完单） | 还原后与完单源误差 < 0.1% |
| 总GMV（除节假日服务费、动调费） | 司机GMV − 春节服务费 − 动调费 | 比完单源 GMV 低 1.37%（9 月） |
| 月补贴 | 当月平台+商家补贴合计 | 与券/营销补贴口径一致 |
| 补贴率 | 月补贴 / 总GMV | 36/39 行完全吻合（其余为 0 除） |
| 毛利 | **毛利率** = TR − 补贴率 | 39/39 吻合 |
| 月盈利 | **毛利额** = 总GMV × TR − 月补贴（未扣固定成本） | 39/39 吻合，与「毛利」相差一个 ×GMV |

**城市活动看板（单城单品牌 × 日，251 行 × 162 列）**

| 看板列 | 真实口径 | 验证 |
|---|---|---|
| 总GMV | 全部完单 GMV | 与完单源司机GMV 一致 |
| TRGMV | 剔除 0TR 单后的 GMV | 客单价/抽成率的分母 |
| 单量 | 完单量（月合计列=日均） | 与完单源一致 |
| 客单价 | TRGMV / 单量 | 逐日精确吻合 |
| 司机收入 | 司机当日应收 | 与完单源一致 |
| TR | 平台抽成率 | 与完单源 tr_rate 一致 |
| 商家补贴率 | 商家补贴 / TRGMV | 逐日吻合 |
| 毛利 | **毛利率** = TR − 商家补贴率 | 逐日吻合 |
| 利润金额 | **毛利额** = 毛利率 × TRGMV | 逐日吻合（名字叫利润，其实没扣固定成本） |
| 钱效（花费/单量） | 商家补贴 / 单量 | 逐日吻合 |
| 人均完单 | 单量 / 完单司机数 | 逐日吻合 |
| 在线/完单/首单司机数、在线时长 | 运力表按供应商汇总；首单司机数为区间去重 | 与运力表一致 |

看板里 19~51 行是营销活动、61~251 行是卡券商品，只是把营销明细和券明细按日摊开，没有额外口径。
关键提醒：看板的 **「毛利」「利润」都是比率，「月盈利」「利润金额」才是金额**，且都没扣固定成本，不能直接当财务利润用。

### 运行命令

```bash
python -m pipeline.real.run init
python -m pipeline.real.run ingest                 # Excel → ODS（全量刷新）
python -m pipeline.real.run build                  # DWD → DWS → ADS（284 天）
python -m pipeline.real.run build --dt 2026-09-01  # 单日重跑
python -m pipeline.real.run quality
python -m pipeline.real.run reconcile
python scripts/sync_ads.py                          # 真实 ADS → ecom-nl2sql-java
```

### 下游消费（问数项目）

`scripts/sync_ads.py` 把真实 ADS 映射成 `ecom-nl2sql-java` 需要的三张宽表（`ads_city_day_metric`、`ads_driver_day_metric`、`ads_coupon_day_metric`），再同步到 `ecom-nl2sql-java/data/ecom_platform.db`（问数项目侧的表名与列名沿用其历史语义模型，不随中台改名）：

| 问数指标 | 真实口径 |
|---|---|
| 成交额 / 订单量 / 客单价 | `ads_city_day` 的出行侧 GMV、完单量 |
| 取消率 | 应答后（运力方 + 乘客）取消量 /（完单量 + 取消量） |
| 购卡人数 / 核销人数 / 核销率 | 卡券分天的购卡人数、核销人数；核销率 = 核销人数 / 购卡人数 |
| 购卡用户数 | 权益卡买家明细的去重买家；只覆盖购卡用户，不能代表全量在线运力 |

券类型统一映射为单日卡 / 单日时段卡 / 多日卡 / 月卡 / 其他；买家分层用近 30 天 tsh 分层（源表司机等级整列为空）。

---

## 十点五、商城：商品分类、运费与退款规则

商城同时卖两类商品，加工口径完全不同，因此单独拆了一条链路：

| 品类 | 商品 | 物流 | 退款 |
|---|---|---|---|
| `virtual` 虚拟权益 | 免佣卡、飞涨卡、周卡、月卡（4 个 SKU） | 无物流单号 | **核销后不可退款**，未核销可全额退 |
| `physical` 实物商品 | 103 个 SKU，六类汽车周边：清洁养护、车内用品、电子电器、安全应急、轮胎轮毂、维修保养 | 必须发货、有物流单号 | 七天无理由，退款只退商品金额，运费不退 |

### 商品维表与事实表

| 表 | 粒度 | 说明 |
|---|---|---|
| `dim_product` | 商品 | 品类（virtual/physical）、子类、是否需物流、单价、净重；实物来自 `conf/product_category.json`，权益卡来自卡券分天的真实商品 |
| `ods_goods_order` | 订单 | 实物订单原始事实：商品、数量、货款、运费、运费区、收货省份、物流单号、状态 |
| `dwd_goods_order` | 订单 | 加 `pay_amount`（货款 + 运费 − 退款）与有效性；运费/物流规则违规的行留痕但 `is_valid=0` |
| `dws_goods_city_day` | 品牌 × 城市 × 子类 × 运费区 × 日 | 成交口径，剔除取消单 |
| `ads_goods_city_day` | 同上 | 加单均、单均运费、运费率、退款率 |
| `ads_mall_category_day` | 品牌 × 城市 × 品类 × 日 | 虚拟 + 实物放进同一张表，带 `mall_gmv`（同一城市日全品类合计）用于算品类占比 |
| `ods_card_refund` → `ads_card_refund_city_day` | 申请 / 品牌 × 城市 × 日 | 权益卡退款申请：申请量、通过量、因核销被拒量、退款金额与通过率 |

### 运费规则（`conf/freight_rule.json`）

运费按**收货省份**判定，与订单归属的业务城市解耦（买家可以把机油寄回老家）：

| 区域 | 省份 | 首重 | 续重 |
|---|---|---|---|
| `free` 江浙沪包邮 | 上海、江苏、浙江 | 0 元 | 0 元 |
| `standard` 常规地区 | 其余省份 | 6 元 | 2 元/kg |
| `remote` 偏远地区 | 新疆、西藏、青海、内蒙古、宁夏、甘肃、海南 | 18 元 | 8 元/kg |

续重按整公斤向上取整；`physical_gmv = goods_amount + freight_amount`，运费单列成 `freight_income`，避免把快递费混进商品流水。
当前库里 7,125 笔实物订单中，包邮 1,759 笔（运费恒为 0）、偏远 1,286 笔（单均 32.2 元）、常规 4,080 笔（单均 9.6 元）。

### 权益卡退款规则

核销即消耗，因此 `ods_card_refund` 里已核销的申请一律 `status=rejected`、`reject_reason=CARD_REDEEMED_NOT_REFUNDABLE`；只有未核销的申请会 `approved` 并产生退款金额。DWD 再做一次兜底判定，`approved` 且 `redeem_orders > 0` 会被打上 `REDEEMED_NOT_REFUNDABLE` 并排除出汇总。

### 质量门禁（都是 block 级）

| 规则 | 含义 |
|---|---|
| `GOODS_FREE_ZONE_FREIGHT` | 江浙沪订单出现运费 |
| `GOODS_REMOTE_NO_FREIGHT` | 偏远地区订单运费为 0 |
| `GOODS_MISSING_LOGISTICS` | 已发货订单缺物流单号 |
| `GOODS_VIRTUAL_ITEM` | 虚拟权益商品混进实物订单表 |
| `GOODS_BAD_AMOUNT` | 金额为负或数量为 0 |
| `REFUND_CARD_REDEEMED` | 已核销权益卡被通过退款 |
| `REFUND_GT_BUY` | 退款金额超过购卡金额 |

### 新增指标（`conf/metrics.json` v2.2，共 46 个）

实物域：`physical_order_cnt`、`goods_amount`、`freight_income`、`physical_gmv`、`avg_freight_fee`、`physical_refund_rate`、`physical_refund_amount`；
品类域：`category_gmv`、`category_gmv_share`；
退款域：`card_refund_applies`、`card_refund_orders`、`card_refund_amount`、`card_refund_rate`、`card_redeem_reject_cnt`。

新增维度 `category` / `sub_category` / `freight_zone`，指标服务与 Agent 直接可用。

### 运行命令

```bash
python -m pipeline.real.run gen-goods                        # 生成实物订单 + 权益卡退款申请并回填 DWD/DWS/ADS
python -m pipeline.real.run gen-goods --start 2026-09-01 --end 2026-09-30
python -m pipeline.real.run reconcile                        # 新增实物 GMV/运费、权益卡退款、品类占比恒等式校验
```

实物订单与退款申请是**合成数据**（`data_source=synthetic_goods` / `synthetic_card_refund`），只借真实维度（品牌 × 城市 × 日、买家 id）与真实量级，Excel 源表里没有物流与收货省份字段。

---

## 十一、演进路线

| 阶段 | 交付物 | 验收标准 |
|---|---|---|
| M0 数据底座 | 数据生成器 + ODS 四张表 | 能生成 92 天数据，脏数据数量与配置一致 |
| M1 分层加工 | DWD/DWS/ADS + 最小调度器 | 任意 dt 重跑 3 次结果一致（幂等测试通过） |
| M2 治理能力 | 质量门禁 + 血缘 + 对账 | 注入的 8 类脏数据全部被对应规则拦下 |
| M3 服务化 | 指标 API + 接 NL2SQL / Agent | NL2SQL 用 ADS 表回答 4 个验收场景 |
| M4 工程化 | 回填、告警、监控、文档 | 能演示"上游漏数 → 门禁拦截 → 修复 → 回刷"完整链路 |

---

## 十二、面试怎么讲

### 一句话定位
> 我做的不是一个 ETL 脚本，而是一套"让所有下游用同一个口径取数"的数据中台：四层数仓保证可重跑，指标注册表保证口径唯一，质量门禁保证脏数据进不来，血缘保证问题可定位。

### 三个能讲深的技术点
1. **口径治理**
   - 问题：同一个 GMV，业务、财务、BI 算出来三个数。
   - 做法：指标注册表是唯一事实源，一个 metric_id 对应公式 + 粒度 + 版本；服务层只认 metric_id；改口径要升版本并留变更记录。
   - 结果：所有下游（NL2SQL、Agent、看板）取的是同一个定义。

2. **幂等重跑**
   - 问题：跑批失败重跑，数据翻倍或口径漂移。
   - 做法：分区覆盖写 + run_key 唯一约束 + 纯函数式加工 + 重跑哈希比对。
   - 结果：同一 dt 跑 N 次，结果完全一致，可放心回刷历史。

3. **质量门禁与对账**
   - 问题：上游改了状态枚举，下游悄悄算错没人发现。
   - 做法：block/warn 分级规则 + 明细汇总对账 + 失败阻断下游。
   - 结果：脏数据在 DWD 就被拦，不会污染指标。

### 常见追问与回答
| 追问 | 回答要点 |
|---|---|
| 为什么不用 dbt/Airflow？ | 先手写最小调度把幂等和依赖验证清楚，量级上来再迁；避免一开始被框架细节淹没 |
| 增量怎么取？迟到数据怎么办？ | 水位 + T+2 回刷窗口，backfill 支持历史修正 |
| ADS 为什么用宽表？ | 服务层优先：NL2SQL 直接查列，避免 pivot 写错；扩展性让位给查询稳定性 |
| 口径变了怎么办？ | 指标注册表升版本 + 新旧口径并行一段时间 + 变更评审，不直接改公式 |
| 为什么不直接查 ODS？ | 性能、口径、权限、稳定性四个理由，服务层做统一收口 |
| 质量规则误报怎么办？ | warn 不阻断、阈值按 7 日均值自适应、规则白名单 |

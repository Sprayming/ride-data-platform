"""真实 Excel 数据的物理表。

与合成数据链路（ods_order / dwd_order_detail / ...）并存，互不影响。

分层约定：
- ODS：保持 Excel 原始粒度，不加唯一约束。同一「品牌×城市×日」出现多行
  代表上游多个批次/供应商报表，原样保留，DWD 才做口径收敛。
- DWD：只做字段清洗与口径判定，不做聚合；坏行留痕（is_valid=0）。
- DWS：按 品牌×城市×日（月）汇总，是指标口径的唯一实现处。
- ADS：宽表，供 NL2SQL / Agent 直接查询。

口径结论（已与源文件交叉验证）：
- 完单量 = 「完单数据源.单量」（与「分时数据源.完单量」「订单.完单量」逐城一致）
- GMV    = 「完单数据源.司机当日GMV」（与「分时/订单.GMV」逐城一致）
- 平台抽成 = 司机当日GMV - 司机当日应收金额 = 总TR
- 「当日完单」「司机数」两列与完单量、运力在线司机数都对不上，口径存疑，
  仅原样保留，不进入任何指标
- 「城市看板」「城市活动看板」是展示层，不落库，公式见 DESIGN.md 第十节
  与完单源逐城比对误差 < 0.1%
"""

DDL = [
    # ---------------- ODS：完单数据源 ----------------
    """
    CREATE TABLE IF NOT EXISTS ods_fin_completion (
        load_id           INTEGER PRIMARY KEY AUTOINCREMENT,
        brand             TEXT,
        dt                TEXT NOT NULL,
        city_name         TEXT NOT NULL,
        completed_raw     REAL,
        driver_cnt_raw    REAL,
        driver_gmv        REAL,
        driver_receivable REAL,
        order_qty         REAL,
        avg_tr            REAL,
        merchant_avg_tr   REAL,
        total_tr          REAL,
        src_sheet         TEXT,
        src_row           INTEGER,
        loaded_at         TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_fin_dt ON ods_fin_completion(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_fin_key ON ods_fin_completion(brand, city_name, dt)",

    # ---------------- ODS：卡券分天 ----------------
    """
    CREATE TABLE IF NOT EXISTS ods_coupon_day (
        load_id              INTEGER PRIMARY KEY AUTOINCREMENT,
        dt                   TEXT NOT NULL,
        brand                TEXT,
        city_name            TEXT,
        product_id           TEXT,
        product_name         TEXT,
        card_type            TEXT,
        card_tags            TEXT,
        creator              TEXT,
        sale_price           REAL,
        init_stock           REAL,
        scene                TEXT,
        driver_level         TEXT,
        sale_revenue         REAL,
        platform_sale_rev    REAL,
        merchant_sale_rev    REAL,
        agent_sale_rev       REAL,
        partner_sale_rev     REAL,
        buyers               REAL,
        buy_rate             REAL,
        redeemers            REAL,
        redeem_rate          REAL,
        redeem_orders        REAL,
        redeem_gmv           REAL,
        city_gmv             REAL,
        redeem_gmv_share     REAL,
        city_b_subsidy_rate  REAL,
        total_subsidy        REAL,
        platform_subsidy     REAL,
        merchant_subsidy     REAL,
        honghu_subsidy       REAL,
        agent_subsidy        REAL,
        partner_subsidy      REAL,
        period_gmv           REAL,
        date_gmv             REAL,
        period_subsidy_rate  REAL,
        date_subsidy_rate    REAL,
        date_subsidy_rate_rev REAL,
        raw_json             TEXT,
        src_sheet            TEXT,
        src_row              INTEGER,
        loaded_at            TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_coupon_dt ON ods_coupon_day(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_coupon_key ON ods_coupon_day(brand, city_name, dt)",

    # ---------------- ODS：运力 ----------------
    """
    CREATE TABLE IF NOT EXISTS ods_capacity (
        load_id                INTEGER PRIMARY KEY AUTOINCREMENT,
        brand                  TEXT,
        year                   INTEGER,
        month                  INTEGER,
        period                 TEXT,
        dt                     TEXT NOT NULL,
        city_name              TEXT,
        supplier               TEXT,
        agent                  TEXT,
        peak_online            REAL,
        peak_valid             REAL,
        peak_conv              REAL,
        online_drivers         REAL,
        first_complete_drivers REAL,
        valid_drivers          REAL,
        valid_conv             REAL,
        answered_drivers       REAL,
        completed_drivers      REAL,
        online_hours           REAL,
        service_hours          REAL,
        complete_rate          REAL,
        avg_online_hours       REAL,
        service_ratio          REAL,
        avg_orders             REAL,
        orders_per_hour        REAL,
        income_per_hour        REAL,
        src_sheet              TEXT,
        src_row                INTEGER,
        loaded_at              TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_cap_dt ON ods_capacity(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_cap_key ON ods_capacity(brand, city_name, dt)",

    # ---------------- DWD：清洗 + 口径判定（不聚合） ----------------
    """
    CREATE TABLE IF NOT EXISTS dwd_fin_completion (
        src_load_id           INTEGER PRIMARY KEY,
        brand                 TEXT,
        city_name             TEXT,
        dt                    TEXT NOT NULL,
        completed_orders      REAL,
        driver_gmv            REAL,
        driver_receivable     REAL,
        platform_take         REAL,
        avg_price             REAL,
        tr_rate               REAL,
        completed_drivers_raw REAL,
        online_drivers_raw    REAL,
        is_valid              INTEGER,
        invalid_reason        TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_fin_dt ON dwd_fin_completion(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_coupon_day (
        src_load_id     INTEGER PRIMARY KEY,
        brand           TEXT,
        city_name       TEXT,
        dt              TEXT NOT NULL,
        product_id      TEXT,
        product_name    TEXT,
        card_type       TEXT,
        card_tags       TEXT,
        buyers          REAL,
        redeemers       REAL,
        redeem_orders   REAL,
        redeem_gmv      REAL,
        city_gmv        REAL,
        sale_revenue    REAL,
        total_subsidy   REAL,
        redeem_rate     REAL,
        redeem_share    REAL,
        is_valid        INTEGER,
        invalid_reason  TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_coupon_dt ON dwd_coupon_day(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_capacity_day (
        src_load_id     INTEGER PRIMARY KEY,
        brand           TEXT,
        city_name       TEXT,
        dt              TEXT NOT NULL,
        supplier        TEXT,
        agent           TEXT,
        peak_online     REAL,
        peak_valid      REAL,
        online_drivers  REAL,
        valid_drivers   REAL,
        completed_drivers REAL,
        online_hours    REAL,
        service_hours   REAL,
        avg_orders      REAL,
        is_valid        INTEGER,
        invalid_reason  TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_cap_dt ON dwd_capacity_day(dt)",
    # ---------------- DWS：品牌×城市×日 ----------------
    """
    CREATE TABLE IF NOT EXISTS dws_fin_city_day (
        dt                TEXT NOT NULL,
        brand             TEXT NOT NULL,
        city_name         TEXT NOT NULL,
        completed_orders  REAL,
        gmv               REAL,
        driver_receivable REAL,
        platform_take     REAL,
        avg_price         REAL,
        tr_rate           REAL,
        batch_cnt         INTEGER,
        completed_drivers_raw REAL,
        online_drivers_raw REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dws_coupon_city_day (
        dt                  TEXT NOT NULL,
        brand               TEXT NOT NULL,
        city_name           TEXT NOT NULL,
        product_cnt         INTEGER,
        buyers              REAL,
        redeemers           REAL,
        redeem_orders       REAL,
        redeem_gmv          REAL,
        city_gmv            REAL,
        sale_revenue        REAL,
        total_subsidy       REAL,
        redeem_rate         REAL,
        redeem_share        REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dws_capacity_city_day (
        dt                TEXT NOT NULL,
        brand             TEXT NOT NULL,
        city_name         TEXT NOT NULL,
        supplier_cnt      INTEGER,
        online_drivers    REAL,
        valid_drivers     REAL,
        completed_drivers REAL,
        peak_online       REAL,
        online_hours      REAL,
        service_hours     REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,

    # ---------------- ADS：指标宽表 ----------------
    """
    CREATE TABLE IF NOT EXISTS ads_city_day (
        dt                   TEXT NOT NULL,
        brand                TEXT NOT NULL,
        city_name            TEXT NOT NULL,
        completed_orders     REAL,
        gmv                  REAL,
        driver_receivable    REAL,
        platform_take        REAL,
        avg_price            REAL,
        tr_rate              REAL,
        completed_drivers_raw REAL,
        online_drivers_raw   REAL,
        online_drivers       REAL,
        valid_drivers        REAL,
        completed_drivers    REAL,
        online_hours         REAL,
        coupon_buyers        REAL,
        coupon_redeemers     REAL,
        coupon_redeem_orders REAL,
        coupon_redeem_gmv    REAL,
        coupon_sale_revenue  REAL,
        coupon_subsidy       REAL,
        coupon_redeem_rate   REAL,
        coupon_redeem_share  REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_city_day_dt ON ads_city_day(dt)",

    # ================= 账单对账（乘客应收口径） =================
    """
    CREATE TABLE IF NOT EXISTS ods_bill_recon (
        load_id              INTEGER PRIMARY KEY AUTOINCREMENT,
        brand                TEXT,
        year                 INTEGER,
        month                INTEGER,
        is_incremental       TEXT,
        dt                   TEXT NOT NULL,
        city_name            TEXT,
        passenger_receivable REAL,
        driver_share         REAL,
        insurance            REAL,
        spring_fee           REAL,
        dynamic_fee          REAL,
        card_subsidy         REAL,
        src_sheet            TEXT,
        src_row              INTEGER,
        loaded_at            TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_bill_dt ON ods_bill_recon(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_bill_key ON ods_bill_recon(brand, city_name, dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_bill_recon (
        src_load_id          INTEGER PRIMARY KEY,
        brand                TEXT,
        city_name            TEXT,
        dt                   TEXT NOT NULL,
        is_incremental       TEXT,
        passenger_receivable REAL,
        spring_fee           REAL,
        dynamic_fee          REAL,
        net_revenue          REAL,
        driver_share         REAL,
        insurance            REAL,
        card_subsidy         REAL,
        is_valid             INTEGER,
        invalid_reason       TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_bill_dt ON dwd_bill_recon(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_bill_city_day (
        dt                   TEXT NOT NULL,
        brand                TEXT NOT NULL,
        city_name            TEXT NOT NULL,
        passenger_receivable REAL,
        spring_fee           REAL,
        dynamic_fee          REAL,
        net_revenue          REAL,
        driver_share         REAL,
        insurance            REAL,
        card_subsidy         REAL,
        batch_cnt            INTEGER,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_bill_city_day (
        dt                   TEXT NOT NULL,
        brand                TEXT NOT NULL,
        city_name            TEXT NOT NULL,
        passenger_receivable REAL,
        net_revenue          REAL,
        driver_share         REAL,
        insurance            REAL,
        spring_fee           REAL,
        dynamic_fee          REAL,
        card_subsidy         REAL,
        driver_share_rate    REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_bill_dt ON ads_bill_city_day(dt)",

    # ================= 订单漏斗 =================
    """
    CREATE TABLE IF NOT EXISTS ods_order_funnel (
        load_id              INTEGER PRIMARY KEY AUTOINCREMENT,
        brand                TEXT,
        year                 INTEGER,
        month                INTEGER,
        dt                   TEXT NOT NULL,
        city_name            TEXT,
        channel              TEXT,
        order_type           TEXT,
        request_cnt          REAL,
        no_capacity_fold_rate REAL,
        compliance_fold_rate REAL,
        matched_cnt          REAL,
        answered_cnt         REAL,
        answer_rate          REAL,
        driver_cancel_cnt    REAL,
        driver_cancel_rate   REAL,
        passenger_cancel_cnt REAL,
        passenger_cancel_rate REAL,
        cs_close_cnt         REAL,
        pk_success_rate      REAL,
        deal_rate            REAL,
        completed_cnt        REAL,
        answer_complete_rate REAL,
        gmv                  REAL,
        avg_price            REAL,
        src_sheet            TEXT,
        src_row              INTEGER,
        loaded_at            TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_order_dt ON ods_order_funnel(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_order_funnel (
        src_load_id     INTEGER PRIMARY KEY,
        brand           TEXT,
        city_name       TEXT,
        dt              TEXT NOT NULL,
        channel         TEXT,
        request_cnt     REAL,
        matched_cnt     REAL,
        answered_cnt    REAL,
        completed_cnt   REAL,
        driver_cancel_cnt    REAL,
        passenger_cancel_cnt REAL,
        cs_close_cnt    REAL,
        gmv             REAL,
        avg_price       REAL,
        is_valid        INTEGER,
        invalid_reason  TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_order_dt ON dwd_order_funnel(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_order_city_day (
        dt              TEXT NOT NULL,
        brand           TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        request_cnt     REAL,
        matched_cnt     REAL,
        answered_cnt    REAL,
        completed_cnt   REAL,
        driver_cancel_cnt    REAL,
        passenger_cancel_cnt REAL,
        cs_close_cnt    REAL,
        gmv             REAL,
        answer_rate     REAL,
        deal_rate       REAL,
        complete_rate   REAL,
        cancel_rate     REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_order_funnel_day (
        dt              TEXT NOT NULL,
        brand           TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        request_cnt     REAL,
        matched_cnt     REAL,
        answered_cnt    REAL,
        completed_cnt   REAL,
        driver_cancel_cnt    REAL,
        passenger_cancel_cnt REAL,
        cs_close_cnt    REAL,
        gmv             REAL,
        answer_rate     REAL,
        deal_rate       REAL,
        complete_rate   REAL,
        cancel_rate     REAL,
        avg_price       REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_funnel_dt ON ads_order_funnel_day(dt)",

    # ================= 分时 =================
    """
    CREATE TABLE IF NOT EXISTS ods_hourly (
        load_id                INTEGER PRIMARY KEY AUTOINCREMENT,
        brand                  TEXT,
        dt                     TEXT NOT NULL,
        city_name              TEXT,
        hour                   INTEGER,
        request_cnt            REAL,
        fold_rate              REAL,
        matched_cnt            REAL,
        match_rate             REAL,
        answered_cnt           REAL,
        answer_rate            REAL,
        completed_cnt          REAL,
        cancel_after_answer    REAL,
        cancel_after_answer_rate REAL,
        deal_rate              REAL,
        completed_drivers      REAL,
        online_drivers         REAL,
        serving_drivers        REAL,
        load_rate              REAL,
        gmv                    REAL,
        online_hours           REAL,
        src_sheet              TEXT,
        src_row                INTEGER,
        loaded_at              TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_hour_dt ON ods_hourly(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_hourly (
        src_load_id            INTEGER PRIMARY KEY,
        brand                  TEXT,
        city_name              TEXT,
        dt                     TEXT NOT NULL,
        hour                   INTEGER,
        request_cnt            REAL,
        matched_cnt            REAL,
        answered_cnt           REAL,
        completed_cnt          REAL,
        cancel_after_answer    REAL,
        gmv                    REAL,
        online_drivers         REAL,
        serving_drivers        REAL,
        online_hours           REAL,
        is_valid               INTEGER,
        invalid_reason         TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_hour_dt ON dwd_hourly(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_hourly_city_day (
        dt              TEXT NOT NULL,
        brand           TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        request_cnt     REAL,
        completed_cnt   REAL,
        gmv             REAL,
        online_hours    REAL,
        peak_completed  REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,

    # ================= 卡券买家明细（买家维度，源 sheet「卡券司机明细」） =================
    """
    CREATE TABLE IF NOT EXISTS ods_coupon_buyer (
        load_id             INTEGER PRIMARY KEY AUTOINCREMENT,
        dt                  TEXT NOT NULL,
        city_name           TEXT,
        brand               TEXT,
        buyer_id            TEXT,
        buyer_name          TEXT,
        buyer_phone         TEXT,
        tsh_level           TEXT,
        product_id          TEXT,
        product_name        TEXT,
        card_start          TEXT,
        card_end            TEXT,
        card_tags           TEXT,
        card_type           TEXT,
        creator             TEXT,
        scene               TEXT,
        buyer_level         TEXT,
        buy_amount          REAL,
        redeem_orders       REAL,
        driver_gmv          REAL,
        online_minutes      REAL,
        peak_online_minutes REAL,
        redeem_amount       REAL,
        cancel_b_rate       REAL,
        cancel_c_rate       REAL,
        refund_amount       REAL,
        src_sheet           TEXT,
        src_row             INTEGER,
        loaded_at           TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_cbuyer_dt ON ods_coupon_buyer(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_cbuyer_id ON ods_coupon_buyer(buyer_id, dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_coupon_buyer (
        src_load_id         INTEGER PRIMARY KEY,
        dt                  TEXT NOT NULL,
        city_name           TEXT,
        brand               TEXT,
        buyer_id            TEXT,
        buyer_level         TEXT,
        tsh_level           TEXT,
        buy_amount          REAL,
        redeem_orders       REAL,
        driver_gmv          REAL,
        redeem_amount       REAL,
        refund_amount       REAL,
        online_minutes      REAL,
        peak_online_minutes REAL,
        is_valid            INTEGER,
        invalid_reason      TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_cbuyer_id ON dwd_coupon_buyer(buyer_id, dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_coupon_buyer_day (
        dt                  TEXT NOT NULL,
        brand               TEXT NOT NULL,
        city_name           TEXT NOT NULL,
        buyer_id            TEXT NOT NULL,
        buyer_level         TEXT,
        tsh_level           TEXT,
        coupon_cnt          INTEGER,
        buy_amount          REAL,
        redeem_orders       REAL,
        redeem_gmv          REAL,
        redeem_amount       REAL,
        refund_amount       REAL,
        online_minutes      REAL,
        peak_online_minutes REAL,
        PRIMARY KEY (dt, brand, city_name, buyer_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dws_cbuyer_day_dt ON dws_coupon_buyer_day(dt)",
    """
    CREATE TABLE IF NOT EXISTS ads_coupon_buyer_day (
        dt                  TEXT NOT NULL,
        brand               TEXT NOT NULL,
        city_name           TEXT NOT NULL,
        buyer_id            TEXT NOT NULL,
        buyer_level         TEXT,
        tsh_level           TEXT,
        coupon_cnt          INTEGER,
        buy_amount          REAL,
        redeem_orders       REAL,
        redeem_gmv          REAL,
        redeem_amount       REAL,
        refund_amount       REAL,
        online_hours        REAL,
        peak_online_hours   REAL,
        PRIMARY KEY (dt, brand, city_name, buyer_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_cbuyer_day_dt ON ads_coupon_buyer_day(dt)",

    # ================= 营销活动（城市营销） =================
    """
    CREATE TABLE IF NOT EXISTS ods_marketing (
        load_id          INTEGER PRIMARY KEY AUTOINCREMENT,
        year             INTEGER,
        month            INTEGER,
        period           TEXT,
        dt               TEXT NOT NULL,
        brand            TEXT,
        city_name        TEXT,
        activity_id      TEXT,
        activity_name    TEXT,
        start_dt         TEXT,
        end_dt           TEXT,
        reward_template  TEXT,
        subsidy_type     TEXT,
        creator          TEXT,
        reviewer         TEXT,
        merchant_ratio   REAL,
        agent_id         TEXT,
        agent_name       TEXT,
        agent_ratio      REAL,
        scene            TEXT,
        driver_level     TEXT,
        predict_b_rate   REAL,
        completed_orders REAL,
        gmv              REAL,
        completed_users  REAL,
        awarded_users    REAL,
        award_rate       REAL,
        reward_amount    REAL,
        platform_subsidy REAL,
        honghu_subsidy   REAL,
        merchant_subsidy REAL,
        agent_cost       REAL,
        partner_cost     REAL,
        src_sheet        TEXT,
        src_row          INTEGER,
        loaded_at        TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_mkt_dt ON ods_marketing(dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_marketing (
        src_load_id      INTEGER PRIMARY KEY,
        dt               TEXT NOT NULL,
        brand            TEXT,
        city_name        TEXT,
        activity_id      TEXT,
        subsidy_type     TEXT,
        completed_orders REAL,
        gmv              REAL,
        awarded_users    REAL,
        reward_amount    REAL,
        platform_subsidy REAL,
        merchant_subsidy REAL,
        agent_cost       REAL,
        partner_cost     REAL,
        is_valid         INTEGER,
        invalid_reason   TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_mkt_dt ON dwd_marketing(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_marketing_city_day (
        dt               TEXT NOT NULL,
        brand            TEXT NOT NULL,
        city_name        TEXT NOT NULL,
        activity_cnt     INTEGER,
        completed_orders REAL,
        gmv              REAL,
        awarded_users    REAL,
        reward_amount    REAL,
        platform_subsidy REAL,
        merchant_subsidy REAL,
        agent_cost       REAL,
        partner_cost     REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_marketing_city_day (
        dt               TEXT NOT NULL,
        brand            TEXT NOT NULL,
        city_name        TEXT NOT NULL,
        activity_cnt     INTEGER,
        completed_orders REAL,
        gmv              REAL,
        awarded_users    REAL,
        reward_amount    REAL,
        platform_subsidy REAL,
        merchant_subsidy REAL,
        agent_cost       REAL,
        partner_cost     REAL,
        subsidy_rate     REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_mkt_dt ON ads_marketing_city_day(dt)",

    # ================= 卖卡收入（付费卡收入视角） =================
    """
    CREATE TABLE IF NOT EXISTS ods_card_revenue (
        load_id            INTEGER PRIMARY KEY AUTOINCREMENT,
        period             TEXT,
        weekday            TEXT,
        dt                 TEXT NOT NULL,
        sale_start_dt      TEXT,
        city_name          TEXT,
        brand              TEXT,
        product_id         TEXT,
        product_name       TEXT,
        subsidy_type       TEXT,
        card_start         TEXT,
        card_end           TEXT,
        time_ranges        TEXT,
        card_tags          TEXT,
        card_type          TEXT,
        creator            TEXT,
        is_weekly_card     TEXT,
        sale_price         REAL,
        init_stock         REAL,
        scene              TEXT,
        driver_level       TEXT,
        total_sale_revenue REAL,
        platform_sale_rev  REAL,
        merchant_sale_rev  REAL,
        partner_sale_rev   REAL,
        agent_sale_rev     REAL,
        buyers             REAL,
        buy_rate           REAL,
        redeemers          REAL,
        redeem_rate        REAL,
        redeem_orders      REAL,
        redeem_gmv         REAL,
        total_subsidy      REAL,
        platform_subsidy   REAL,
        merchant_subsidy   REAL,
        honghu_subsidy     REAL,
        partner_subsidy    REAL,
        period_gmv         REAL,
        date_gmv           REAL,
        loss_rate_src      REAL,
        day_card_equiv     REAL,
        b_subsidy          REAL,
        cost_efficiency    REAL,
        raw_json           TEXT,
        src_sheet          TEXT,
        src_row            INTEGER,
        loaded_at          TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_rev_dt ON ods_card_revenue(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_rev_key ON ods_card_revenue(brand, city_name, dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_card_revenue (
        src_load_id     INTEGER PRIMARY KEY,
        dt              TEXT NOT NULL,
        city_name       TEXT,
        brand           TEXT,
        product_id      TEXT,
        subsidy_type    TEXT,
        card_type       TEXT,
        is_weekly_card  TEXT,
        sale_revenue    REAL,
        platform_sale_rev REAL,
        merchant_sale_rev REAL,
        partner_sale_rev REAL,
        agent_sale_rev   REAL,
        subsidy         REAL,
        net_revenue     REAL,
        buyers          REAL,
        redeemers       REAL,
        redeem_orders   REAL,
        redeem_gmv      REAL,
        is_valid        INTEGER,
        invalid_reason  TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_rev_dt ON dwd_card_revenue(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_card_revenue_city_day (
        dt               TEXT NOT NULL,
        brand            TEXT NOT NULL,
        city_name        TEXT NOT NULL,
        product_cnt      INTEGER,
        batch_cnt        INTEGER,
        sale_revenue     REAL,
        platform_sale_rev REAL,
        merchant_sale_rev REAL,
        partner_sale_rev REAL,
        agent_sale_rev   REAL,
        subsidy          REAL,
        net_revenue      REAL,
        buyers           REAL,
        redeemers        REAL,
        redeem_orders    REAL,
        redeem_gmv       REAL,
        net_margin       REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_card_revenue_city_day (
        dt               TEXT NOT NULL,
        brand            TEXT NOT NULL,
        city_name        TEXT NOT NULL,
        product_cnt      INTEGER,
        sale_revenue     REAL,
        platform_sale_rev REAL,
        merchant_sale_rev REAL,
        partner_sale_rev REAL,
        agent_sale_rev   REAL,
        subsidy          REAL,
        net_revenue      REAL,
        buyers           REAL,
        redeemers        REAL,
        redeem_orders    REAL,
        redeem_gmv       REAL,
        net_margin       REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_rev_dt ON ads_card_revenue_city_day(dt)",
    # ---------------- 司机日事实（考核表模板 + 城市日校准，合成数据） ----------------
    """
    CREATE TABLE IF NOT EXISTS ods_driver_assessment (
        load_id                      TEXT PRIMARY KEY,
        dt                           TEXT NOT NULL,
        driver_id                    TEXT NOT NULL,
        driver_name                  TEXT,
        activation_time              TEXT,
        operation_status             TEXT,
        city_name                    TEXT NOT NULL,
        first_order_time             TEXT,
        last_order_time              TEXT,
        supplier                     TEXT,
        agent                        TEXT,
        fleet_name                   TEXT,
        online_hours                 REAL,
        service_hours_ratio          REAL,
        peak_online_ratio            REAL,
        peak_service_ratio           REAL,
        answered_orders              INTEGER,
        completed_orders             INTEGER,
        driver_cancel_after_accept   INTEGER,
        passenger_cancel_after_accept INTEGER,
        cs_cancel_after_accept       INTEGER,
        completion_rate              REAL,
        paid_orders                  INTEGER,
        passenger_payable            REAL,
        driver_receivable            REAL,
        reward_amount                REAL,
        online_days                  INTEGER,
        completed_days               INTEGER,
        peak_online_hours            REAL,
        completion_rate_7d           REAL,
        data_source                  TEXT,
        loaded_at                    TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_drv_dt ON ods_driver_assessment(dt, city_name)",
    "CREATE INDEX IF NOT EXISTS idx_ods_drv_id ON ods_driver_assessment(driver_id, dt)",
    """
    CREATE TABLE IF NOT EXISTS dwd_driver_assessment (
        src_load_id          TEXT PRIMARY KEY,
        dt                   TEXT NOT NULL,
        driver_id            TEXT NOT NULL,
        driver_name          TEXT,
        city_name            TEXT NOT NULL,
        supplier             TEXT,
        agent                TEXT,
        completed_orders     INTEGER,
        paid_orders          INTEGER,
        gmv                  REAL,
        driver_receivable    REAL,
        platform_take        REAL,
        avg_price            REAL,
        online_hours         REAL,
        answered_orders      INTEGER,
        driver_cancel_cnt    INTEGER,
        passenger_cancel_cnt INTEGER,
        cs_cancel_cnt        INTEGER,
        completion_rate      REAL,
        is_valid             INTEGER,
        invalid_reason       TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_drv_dt ON dwd_driver_assessment(dt, city_name)",
    "CREATE INDEX IF NOT EXISTS idx_dwd_drv_id ON dwd_driver_assessment(driver_id, dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_driver_assessment_city_day (
        dt                   TEXT NOT NULL,
        city_name            TEXT NOT NULL,
        active_drivers       INTEGER,
        completed_drivers    INTEGER,
        completed_orders     INTEGER,
        gmv                  REAL,
        driver_receivable    REAL,
        platform_take        REAL,
        online_hours         REAL,
        avg_price            REAL,
        avg_orders_per_driver REAL,
        PRIMARY KEY (dt, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_driver_day (
        dt                   TEXT NOT NULL,
        driver_id            TEXT NOT NULL,
        driver_name          TEXT,
        city_name            TEXT NOT NULL,
        supplier             TEXT,
        agent                TEXT,
        completed_orders     INTEGER,
        gmv                  REAL,
        driver_receivable    REAL,
        platform_take        REAL,
        avg_price            REAL,
        online_hours         REAL,
        answered_orders      INTEGER,
        completion_rate      REAL,
        driver_cancel_cnt    INTEGER,
        passenger_cancel_cnt INTEGER,
        cs_cancel_cnt        INTEGER,
        data_source          TEXT,
        PRIMARY KEY (dt, driver_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_drv_id ON ads_driver_day(driver_id, dt)",
    "CREATE INDEX IF NOT EXISTS idx_ads_drv_city ON ads_driver_day(dt, city_name)",

    # ================= 商品维度（虚拟权益 + 实物商品共用） =================
    """
    CREATE TABLE IF NOT EXISTS dim_product (
        product_id       TEXT PRIMARY KEY,
        product_name     TEXT,
        category         TEXT NOT NULL,
        sub_category     TEXT,
        need_logistics   INTEGER,
        unit_price       REAL,
        weight_g         REAL,
        data_source      TEXT,
        updated_at       TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dim_product_cat ON dim_product(category, sub_category)",

    # ================= 实物商品订单（商城实物域） =================
    # 颗粒度：一笔订单一行。收货省份决定运费区，与业务城市解耦（买家可以把机油寄回老家）。
    """
    CREATE TABLE IF NOT EXISTS ods_goods_order (
        load_id           INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id          TEXT NOT NULL,
        dt                TEXT NOT NULL,
        brand             TEXT,
        city_name         TEXT,
        driver_id         TEXT,
        product_id        TEXT,
        product_name      TEXT,
        category          TEXT,
        sub_category      TEXT,
        qty               INTEGER,
        unit_price        REAL,
        goods_amount      REAL,
        freight_amount    REAL,
        freight_zone      TEXT,
        receiver_province TEXT,
        receiver_city     TEXT,
        logistics_no      TEXT,
        order_status      TEXT,
        refund_amount     REAL,
        created_at        TEXT,
        data_source       TEXT,
        loaded_at         TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_goods_dt ON ods_goods_order(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_goods_oid ON ods_goods_order(order_id)",
    """
    CREATE TABLE IF NOT EXISTS dwd_goods_order (
        src_load_id       INTEGER PRIMARY KEY,
        order_id          TEXT,
        dt                TEXT NOT NULL,
        brand             TEXT,
        city_name         TEXT,
        driver_id         TEXT,
        product_id        TEXT,
        product_name      TEXT,
        category          TEXT,
        sub_category      TEXT,
        qty               INTEGER,
        unit_price        REAL,
        goods_amount      REAL,
        freight_amount    REAL,
        freight_zone      TEXT,
        receiver_province TEXT,
        receiver_city     TEXT,
        logistics_no      TEXT,
        order_status      TEXT,
        refund_amount     REAL,
        pay_amount        REAL,
        is_valid          INTEGER,
        invalid_reason    TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_goods_dt ON dwd_goods_order(dt)",
    "CREATE INDEX IF NOT EXISTS idx_dwd_goods_zone ON dwd_goods_order(freight_zone, dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_goods_city_day (
        dt              TEXT NOT NULL,
        brand           TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        category        TEXT NOT NULL,
        sub_category    TEXT NOT NULL,
        freight_zone    TEXT NOT NULL,
        order_cnt       INTEGER,
        goods_amount    REAL,
        freight_amount  REAL,
        gmv             REAL,
        refund_orders   INTEGER,
        refund_amount   REAL,
        buyers          INTEGER,
        PRIMARY KEY (dt, brand, city_name, category, sub_category, freight_zone)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_goods_city_day (
        dt              TEXT NOT NULL,
        brand           TEXT NOT NULL,
        city_name       TEXT NOT NULL,
        category        TEXT NOT NULL,
        sub_category    TEXT NOT NULL,
        freight_zone    TEXT NOT NULL,
        order_cnt       INTEGER,
        goods_amount    REAL,
        freight_amount  REAL,
        gmv             REAL,
        refund_orders   INTEGER,
        refund_amount   REAL,
        buyers          INTEGER,
        avg_order_amount REAL,
        avg_freight     REAL,
        freight_ratio   REAL,
        refund_rate     REAL,
        PRIMARY KEY (dt, brand, city_name, category, sub_category, freight_zone)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_goods_dt ON ads_goods_city_day(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ads_goods_zone ON ads_goods_city_day(freight_zone, dt)",
    # 商城品类视角：虚拟权益（卖卡收入）与实物商品放进同一张宽表，便于算品类占比。
    # 颗粒度只到品类（virtual/physical），子类看 ads_goods_city_day。
    """
    CREATE TABLE IF NOT EXISTS ads_mall_category_day (
        dt             TEXT NOT NULL,
        brand          TEXT NOT NULL,
        city_name      TEXT NOT NULL,
        category       TEXT NOT NULL,
        order_cnt      REAL,
        gmv            REAL,
        freight_income REAL,
        refund_orders  REAL,
        refund_amount  REAL,
        buyers         REAL,
        mall_gmv       REAL,
        PRIMARY KEY (dt, brand, city_name, category)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_mall_dt ON ads_mall_category_day(dt)",

    # ================= 权益卡退款申请（核销后不可退） =================
    # 权益卡是虚拟商品，核销即消耗；已核销的申请必须被拒，reject_reason 留痕。
    """
    CREATE TABLE IF NOT EXISTS ods_card_refund (
        load_id       INTEGER PRIMARY KEY AUTOINCREMENT,
        refund_id     TEXT NOT NULL,
        dt            TEXT NOT NULL,
        brand         TEXT,
        city_name     TEXT,
        driver_id     TEXT,
        product_id    TEXT,
        product_name  TEXT,
        buy_amount    REAL,
        redeem_orders REAL,
        refund_amount REAL,
        status        TEXT,
        reject_reason TEXT,
        applied_at    TEXT,
        handled_at    TEXT,
        data_source   TEXT,
        loaded_at     TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ods_card_refund_dt ON ods_card_refund(dt)",
    "CREATE INDEX IF NOT EXISTS idx_ods_card_refund_id ON ods_card_refund(refund_id)",
    """
    CREATE TABLE IF NOT EXISTS dwd_card_refund (
        src_load_id    INTEGER PRIMARY KEY,
        refund_id      TEXT,
        dt             TEXT NOT NULL,
        brand          TEXT,
        city_name      TEXT,
        driver_id      TEXT,
        product_id     TEXT,
        product_name   TEXT,
        buy_amount     REAL,
        redeem_orders  REAL,
        refund_amount  REAL,
        status         TEXT,
        reject_reason  TEXT,
        applied_at     TEXT,
        handled_at     TEXT,
        is_valid       INTEGER,
        invalid_reason TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dwd_card_refund_dt ON dwd_card_refund(dt)",
    """
    CREATE TABLE IF NOT EXISTS dws_card_refund_city_day (
        dt                 TEXT NOT NULL,
        brand              TEXT NOT NULL,
        city_name          TEXT NOT NULL,
        apply_cnt          INTEGER,
        approved_cnt       INTEGER,
        rejected_cnt       INTEGER,
        rejected_redeem_cnt INTEGER,
        apply_amount       REAL,
        refund_amount      REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ads_card_refund_city_day (
        dt                  TEXT NOT NULL,
        brand               TEXT NOT NULL,
        city_name           TEXT NOT NULL,
        apply_cnt           INTEGER,
        approved_cnt        INTEGER,
        rejected_cnt        INTEGER,
        rejected_redeem_cnt INTEGER,
        apply_amount        REAL,
        refund_amount       REAL,
        approve_rate        REAL,
        redeem_reject_rate  REAL,
        PRIMARY KEY (dt, brand, city_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ads_card_refund_dt ON ads_card_refund_city_day(dt)",
]

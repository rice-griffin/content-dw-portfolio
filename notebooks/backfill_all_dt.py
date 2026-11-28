# Databricks notebook source
# 多日回补：按 dt 逐日执行 DWD → DWS → ADS
# 分区级续跑：启动时读 dw.dwd_event_detail 已落地的 dt，已完成的分区直接跳过
# 单分区失败最多重试 MAX_RETRY 次，失败不影响后续分区，结束时打印待补清单
# 前提：ods_event_log 中已有 2026-10-26 ~ 2026-11-01 七个日期的数据

DATES = [
    "2026-10-26", "2026-10-27", "2026-10-28",
    "2026-10-29", "2026-10-30", "2026-10-31",
    "2026-11-01",
]

MAX_RETRY = 2


def run_dt(dt):
    # ---------- DWD：清洗 + 去重 ----------
    spark.sql(f"""
    INSERT OVERWRITE TABLE dw.dwd_event_detail PARTITION (dt = '{dt}')
    SELECT
      concat(user_id, '_', item_id, '_', event_type, '_', event_time) AS event_id,
      user_id,
      item_id,
      event_type,
      to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss') AS event_ts,
      page,
      CASE WHEN stay_ms > 0 AND stay_ms <= 1800000 THEN stay_ms ELSE NULL END AS stay_ms,
      CASE WHEN device IN ('ios','android') THEN device ELSE 'unknown' END AS device
    FROM (
      SELECT *,
        ROW_NUMBER() OVER (
          PARTITION BY user_id, item_id, event_type, event_time
          ORDER BY event_time
        ) AS rn
      FROM dw.ods_event_log
      WHERE dt = '{dt}'
    ) t
    WHERE rn = 1
      AND user_id IS NOT NULL
      AND item_id IS NOT NULL
      AND event_type IN ('expose','click','like','fav','comment')
    """)

    # ---------- DWS：用户日汇总 ----------
    spark.sql(f"""
    INSERT OVERWRITE TABLE dw.dws_user_day PARTITION (dt = '{dt}')
    SELECT
      user_id,
      SUM(CASE WHEN event_type = 'expose' THEN 1 ELSE 0 END) AS expose_cnt,
      SUM(CASE WHEN event_type = 'click'  THEN 1 ELSE 0 END) AS click_cnt,
      SUM(CASE WHEN event_type IN ('like','fav','comment') THEN 1 ELSE 0 END) AS engage_cnt,
      COUNT(item_id) AS touch_item_cnt,
      ROUND(AVG(CASE WHEN event_type = 'click' THEN stay_ms END) / 1000, 2) AS avg_stay_sec,
      MAX(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS is_active
    FROM dw.dwd_event_detail
    WHERE dt = '{dt}'
    GROUP BY user_id
    """)

    # ---------- DWS：内容日汇总 ----------
    spark.sql(f"""
    INSERT OVERWRITE TABLE dw.dws_item_day PARTITION (dt = '{dt}')
    SELECT
      item_id,
      COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END) AS expose_uv,
      COUNT(DISTINCT CASE WHEN event_type = 'click'  THEN user_id END) AS click_uv,
      COUNT(DISTINCT CASE WHEN event_type IN ('like','fav','comment') THEN user_id END) AS engage_uv,
      ROUND(COUNT(DISTINCT CASE WHEN event_type = 'click' THEN user_id END)
            / NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END), 0), 4) AS ctr,
      ROUND(AVG(CASE WHEN event_type = 'click' THEN stay_ms END) / 1000, 2) AS avg_stay_sec
    FROM dw.dwd_event_detail
    WHERE dt = '{dt}'
    GROUP BY item_id
    """)

    # ---------- ADS：转化漏斗 ----------
    # ADS 表用「列清单 + SELECT 中带 dt 常量」写入，静态 PARTITION 子句在这两张表上不生效
    spark.sql(f"""
    INSERT OVERWRITE TABLE dw.ads_funnel_day (step_no, step_name, uv, conv_rate, dt)
    WITH s AS (
        SELECT
            COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END) AS s1,
            COUNT(DISTINCT CASE WHEN event_type = 'click'  THEN user_id END) AS s2,
            COUNT(DISTINCT CASE WHEN event_type IN ('like','fav','comment') THEN user_id END) AS s3
        FROM dw.dwd_event_detail
        WHERE dt = '{dt}'
    )
    SELECT CAST(1 AS INT), '曝光', CAST(s1 AS BIGINT), CAST(1.0 AS DOUBLE), '{dt}' FROM s
    UNION ALL SELECT 2, '点击', CAST(s2 AS BIGINT), CAST(ROUND(s2 / NULLIF(s1,0), 4) AS DOUBLE), '{dt}' FROM s
    UNION ALL SELECT 3, '互动', CAST(s3 AS BIGINT), CAST(ROUND(s3 / NULLIF(s2,0), 4) AS DOUBLE), '{dt}' FROM s
    UNION ALL SELECT 4, '曝光到互动转化', CAST(s3 AS BIGINT), CAST(ROUND(s3 / NULLIF(s1,0), 4) AS DOUBLE), '{dt}' FROM s
    """)

    # ---------- ADS：用户分层 ----------
    spark.sql(f"""
    INSERT OVERWRITE TABLE dw.ads_user_segment (segment, user_cnt, user_ratio, avg_click, dt)
    SELECT
        segment,
        CAST(COUNT(*) AS BIGINT) AS user_cnt,
        CAST(ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS DOUBLE) AS user_ratio,
        CAST(ROUND(AVG(click_cnt), 1) AS DOUBLE) AS avg_click,
        '{dt}' AS dt
    FROM (
        SELECT
            user_id, click_cnt, engage_cnt,
            CASE
                WHEN engage_cnt >= 3 THEN '深度互动'
                WHEN engage_cnt >= 1 THEN '轻互动'
                WHEN click_cnt  >= 1 THEN '只看不互动'
                ELSE '无效曝光'
            END AS segment
        FROM dw.dws_user_day
        WHERE dt = '{dt}'
    ) t
    GROUP BY segment
    """)

    # ---------- 每日核对 ----------
    row = spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM dw.dwd_event_detail WHERE dt='{dt}')            AS dwd_rows,
      (SELECT COUNT(DISTINCT user_id) FROM dw.dwd_event_detail
        WHERE dt='{dt}' AND event_type='expose')                             AS expose_uv,
      (SELECT COUNT(DISTINCT user_id) FROM dw.dwd_event_detail
        WHERE dt='{dt}' AND event_type='click')                              AS click_uv,
      (SELECT COUNT(DISTINCT user_id) FROM dw.dwd_event_detail
        WHERE dt='{dt}' AND event_type IN ('like','fav','comment'))          AS engage_uv
    """).first()
    print(f"{dt}  dwd={row.dwd_rows}  expose={row.expose_uv}  click={row.click_uv}  engage={row.engage_uv}")


# 断点续跑：已落地的分区不再重复计算
try:
    done = {r["dt"] for r in spark.sql("SELECT DISTINCT dt FROM dw.dwd_event_detail").collect()}
except Exception:
    done = set()

failed = []
for dt in DATES:
    if dt in done:
        print(f"{dt}  已落地，跳过")
        continue
    ok = False
    for attempt in range(1, MAX_RETRY + 1):
        try:
            run_dt(dt)
            ok = True
            break
        except Exception as e:
            print(f"{dt}  第 {attempt} 次执行失败：{type(e).__name__}: {str(e)[:120]}")
    if not ok:
        failed.append(dt)

if failed:
    print("待补分区：" + "、".join(failed) + "（重跑本 cell 只会补这些分区）")
else:
    print("多日回补完成")

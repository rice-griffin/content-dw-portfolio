# Databricks notebook source
# 五类数据校验：一次执行输出全部结果
# 在 Python cell 中整体运行，SQL 以字符串内嵌，不依赖 %sql cell

CHECKS = [
    (
        "1) 接入行数波动（各日相对中位数偏离 < 30%）",
        """
        WITH daily AS (
            SELECT dt, COUNT(*) AS cnt
            FROM {src}
            WHERE dt BETWEEN '2026-10-26' AND '2026-11-01'
            GROUP BY dt
        ), med AS (
            SELECT percentile_approx(cnt, 0.5) AS med_cnt FROM daily
        )
        SELECT dt, cnt, med_cnt,
               ROUND(ABS(cnt - med_cnt) / med_cnt, 4) AS deviation,
               CASE WHEN ABS(cnt - med_cnt) / med_cnt > 0.3 THEN '异常' ELSE '通过' END AS result
        FROM daily CROSS JOIN med
        ORDER BY dt
        """,
    ),
    (
        "2) 明细主键唯一（重复行应为 0）",
        """
        SELECT COUNT(*) AS total_rows,
               COUNT(DISTINCT event_id) AS unique_rows,
               COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_rows,
               CASE WHEN COUNT(*) - COUNT(DISTINCT event_id) = 0 THEN '通过' ELSE '异常' END AS result
        FROM dw.dwd_event_detail
        WHERE dt = '2026-11-01'
        """,
    ),
    (
        "3) 停留时长空值率（< 5%）",
        """
        SELECT ROUND(AVG(CASE WHEN stay_ms IS NULL THEN 1 ELSE 0 END), 4) AS null_rate,
               CASE WHEN AVG(CASE WHEN stay_ms IS NULL THEN 1 ELSE 0 END) < 0.05
                    THEN '通过' ELSE '异常' END AS result
        FROM dw.dwd_event_detail
        WHERE dt = '2026-11-01'
        """,
    ),
    (
        "4) 行为类型值域（越界记录应为 0）",
        """
        SELECT COUNT(*) AS out_of_range,
               CASE WHEN COUNT(*) = 0 THEN '通过' ELSE '异常' END AS result
        FROM dw.dwd_event_detail
        WHERE dt = '2026-11-01'
          AND event_type NOT IN ('expose', 'click', 'like', 'fav', 'comment')
        """,
    ),
    (
        "5) 层间对账（DWD 行数 = DWS 三类计数之和）",
        """
        SELECT dwd_cnt, dws_cnt,
               CASE WHEN dwd_cnt = dws_cnt THEN '通过' ELSE '异常' END AS result
        FROM (SELECT COUNT(*) AS dwd_cnt FROM dw.dwd_event_detail WHERE dt = '2026-11-01') dwd
        CROSS JOIN (
            SELECT SUM(COALESCE(expose_cnt, 0) + COALESCE(click_cnt, 0) + COALESCE(engage_cnt, 0)) AS dws_cnt
            FROM dw.dws_user_day
            WHERE dt = '2026-11-01'
        ) dws
        """,
    ),
]

# 第 1 条优先看 ODS（最接近接入口径）；若 ODS 只落了一天，回退到 DWD 观察波动
ods_days = spark.sql("SELECT COUNT(DISTINCT dt) AS n FROM dw.ods_event_log").first()["n"]
src = "dw.ods_event_log" if ods_days >= 7 else "dw.dwd_event_detail"
print("行数波动校验表：" + src + "（ODS 覆盖 " + str(ods_days) + " 天）")

for title, sql in CHECKS:
    print("\n" + "=" * 60)
    print(title)
    display(spark.sql(sql.format(src=src).strip()))

-- ============================================================
-- 五类数据校验（dt = 2026-11-01，行数波动覆盖 10-26 ~ 11-01）
-- 执行方式：%sql cell 内逐条运行；注释使用 --，只在 SQL 语法下有效
-- 判定阈值写在每条 SQL 的注释里
-- ============================================================

-- ------------------------------------------------------------
-- 1) 接入行数波动：各日相对中位数偏离应 < 30%
--    预期：10-31 偏离 -40%，判定为采集中断
-- ------------------------------------------------------------
WITH daily AS (
    SELECT dt, COUNT(*) AS cnt
    FROM dw.ods_event_log
    WHERE dt BETWEEN '2026-10-26' AND '2026-11-01'
    GROUP BY dt
), med AS (
    SELECT percentile_approx(cnt, 0.5) AS med_cnt FROM daily
)
SELECT
    dt,
    cnt,
    med_cnt,
    ROUND(ABS(cnt - med_cnt) / med_cnt, 4) AS deviation,
    CASE WHEN ABS(cnt - med_cnt) / med_cnt > 0.3 THEN '异常' ELSE '通过' END AS result
FROM daily CROSS JOIN med
ORDER BY dt;

-- ------------------------------------------------------------
-- 2) 明细主键唯一：重复行应为 0
-- ------------------------------------------------------------
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT event_id) AS unique_rows,
    COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_rows,
    CASE WHEN COUNT(*) - COUNT(DISTINCT event_id) = 0 THEN '通过' ELSE '异常' END AS result
FROM dw.dwd_event_detail
WHERE dt = '2026-11-01';

-- ------------------------------------------------------------
-- 3) 关键字段空值率：停留时长空值率应 < 5%
--    脏值（<= 0 或 > 1800000 毫秒）在 DWD 层已置空，此处统计置空占比
-- ------------------------------------------------------------
SELECT
    ROUND(AVG(CASE WHEN stay_ms IS NULL THEN 1 ELSE 0 END), 4) AS null_rate,
    CASE WHEN AVG(CASE WHEN stay_ms IS NULL THEN 1 ELSE 0 END) < 0.05
         THEN '通过' ELSE '异常' END AS result
FROM dw.dwd_event_detail
WHERE dt = '2026-11-01';

-- ------------------------------------------------------------
-- 4) 枚举值域：行为类型越界记录应为 0
-- ------------------------------------------------------------
SELECT
    COUNT(*) AS out_of_range,
    CASE WHEN COUNT(*) = 0 THEN '通过' ELSE '异常' END AS result
FROM dw.dwd_event_detail
WHERE dt = '2026-11-01'
  AND event_type NOT IN ('expose', 'click', 'like', 'fav', 'comment');

-- ------------------------------------------------------------
-- 5) 层间对账：DWD 明细行数 应等于 DWS 三类计数之和
-- ------------------------------------------------------------
WITH dwd AS (
    SELECT COUNT(*) AS dwd_cnt FROM dw.dwd_event_detail WHERE dt = '2026-11-01'
), dws AS (
    SELECT SUM(expose_cnt + click_cnt + engage_cnt) AS dws_cnt
    FROM dw.dws_user_day WHERE dt = '2026-11-01'
)
SELECT
    dwd_cnt,
    dws_cnt,
    CASE WHEN dwd_cnt = dws_cnt THEN '通过' ELSE '异常' END AS result
FROM dwd CROSS JOIN dws;

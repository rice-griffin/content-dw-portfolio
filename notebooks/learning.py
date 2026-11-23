# Databricks notebook source
# DBTITLE 1,建立数据仓
spark.sql("CREATE DATABASE IF NOT EXISTS dw COMMENT '内容平台埋点数仓'")
spark.sql("SHOW DATABASES").show()

# COMMAND ----------

# DBTITLE 1,造埋点数据
from pyspark.sql import functions as F

N = 1000000
r = F.col("id") % 100

df = (spark.range(0, N)
  .withColumn("event_type",
      F.when(r < 60, "expose")
       .when(r < 85, "click")
       .when(r < 93, "like")
       .when(r < 97, "fav")
       .otherwise("comment"))
  .withColumn("user_id", F.col("id") % 50000 + 1)
  .withColumn("item_id", F.abs(F.hash(F.col("id"))) % 2000 + 1)
  .withColumn("event_time",
      F.from_unixtime(F.unix_timestamp(F.lit("2026-11-01 00:00:00"))
                      + (F.col("id") % 28800) * 3))
  .withColumn("page", F.when(F.col("id") % 3 == 0, "feed").otherwise("detail"))
  .withColumn("stay_ms", F.abs(F.hash(F.col("id"))) % 180000 + 1000)
  .withColumn("device", F.when(F.col("id") % 2 == 0, "android").otherwise("ios"))
  .withColumn("dt", F.lit("2026-11-01")))

df.write.mode("overwrite").saveAsTable("dw.ods_event_log")
print(df.count())  

# COMMAND ----------

# DBTITLE 1,ODS层验证源头数据
# 查表
spark.sql("SHOW TABLES IN dw").show()
# 抽样看原始埋点
spark.table("dw.ods_event_log").limit(10).show()
# 检查脏数据
spark.table("dw.ods_event_log").filter("stay_ms < 0 or stay_ms is null").count()


# COMMAND ----------

# DBTITLE 1,DWD层建立五层实用表格
# MAGIC %sql
# MAGIC -- DWD 明细层
# MAGIC CREATE TABLE IF NOT EXISTS dw.dwd_event_detail (
# MAGIC     event_id   STRING    COMMENT '行为唯一ID，由业务主键拼接',
# MAGIC     user_id    BIGINT    COMMENT '用户ID',
# MAGIC     item_id    BIGINT    COMMENT '内容ID',
# MAGIC     event_type STRING    COMMENT '行为类型：expose/click/like/fav/comment',
# MAGIC     event_ts   TIMESTAMP COMMENT '事件发生时间',
# MAGIC     page       STRING    COMMENT '页面来源',
# MAGIC     stay_ms    BIGINT    COMMENT '停留毫秒，脏值置空',
# MAGIC     device     STRING    COMMENT '设备类型：ios/android/unknown'
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (dt STRING COMMENT '日期分区')
# MAGIC COMMENT '清洗后的行为明细，一次行为一行';
# MAGIC
# MAGIC --  DWS 用户日汇总层
# MAGIC CREATE TABLE IF NOT EXISTS dw.dws_user_day (
# MAGIC     user_id        BIGINT COMMENT '用户ID',
# MAGIC     expose_cnt     BIGINT COMMENT '曝光次数',
# MAGIC     click_cnt      BIGINT COMMENT '点击次数',
# MAGIC     engage_cnt     BIGINT COMMENT '互动次数（赞/藏/评）',
# MAGIC     touch_item_cnt BIGINT COMMENT '当日触达内容次数，含重复',
# MAGIC     avg_stay_sec   DOUBLE COMMENT '点击后的平均停留秒数',
# MAGIC     is_active      BIGINT COMMENT '当日是否有有效点击：1/0'
# MAGIC )
# MAGIC USING PARQUET
# MAGIC PARTITIONED BY (dt STRING COMMENT '日期分区')
# MAGIC COMMENT '用户日粒度汇总';
# MAGIC
# MAGIC --内容汇总层
# MAGIC CREATE TABLE IF NOT EXISTS dw.dws_item_day (
# MAGIC   item_id      BIGINT COMMENT '内容ID',
# MAGIC   expose_uv    BIGINT COMMENT '曝光去重人数',
# MAGIC   click_uv     BIGINT COMMENT '点击去重人数',
# MAGIC   engage_uv    BIGINT COMMENT '互动去重人数',
# MAGIC   ctr          DOUBLE COMMENT '点击率 = click_uv / expose_uv',
# MAGIC   avg_stay_sec DOUBLE COMMENT '点击后平均停留秒数'
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (dt STRING COMMENT '日期分区')
# MAGIC COMMENT '内容日粒度汇总';
# MAGIC
# MAGIC --应用层1
# MAGIC CREATE TABLE IF NOT EXISTS dw.ads_funnel_day (
# MAGIC     step_no   INT    COMMENT '漏斗步骤序号',
# MAGIC     step_name STRING COMMENT '步骤名称',
# MAGIC     uv        BIGINT COMMENT '该步骤去重人数',
# MAGIC     conv_rate DOUBLE COMMENT '相对上一步或首步的转化率'
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (dt STRING COMMENT '日期分区')
# MAGIC COMMENT '日粒度内容消费转化漏斗';
# MAGIC
# MAGIC
# MAGIC
# MAGIC --应用层2
# MAGIC CREATE TABLE IF NOT EXISTS dw.ads_user_segment(
# MAGIC   segment    STRING COMMENT '用户分层名称',
# MAGIC   user_cnt   BIGINT COMMENT '该层人数',
# MAGIC   user_ratio DOUBLE COMMENT '该层占比',
# MAGIC   avg_click  DOUBLE COMMENT '该层人均点击次数'
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (dt STRING COMMENT '日期分区')
# MAGIC COMMENT '日粒度用户分层结果';
# MAGIC show create table dw.dwd_event_detail
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,手动加入重复值
# 先看当前ODS、DWD各有多少行
spark.sql("SELECT count(*) as ods_cnt FROM dw.ods_event_log WHERE dt='2026-11-01'").show()
spark.sql("SELECT count(*) as dwd_cnt FROM dw.dwd_event_detail WHERE dt='2026-11-01'").show()

# 第二步：往ODS追加1000条完全重复的数据
spark.sql("""
INSERT INTO dw.ods_event_log
SELECT * FROM dw.ods_event_log 
WHERE dt='2026-11-01'
LIMIT 1000
""")

# 第三步：再看ODS行数
spark.sql("SELECT count(*) as ods_after_cnt FROM dw.ods_event_log WHERE dt='2026-11-01'").show()


# COMMAND ----------

# DBTITLE 1,DWD层数据清洗
spark.sql("""
INSERT OVERWRITE TABLE dw.dwd_event_detail PARTITION (dt = '2026-11-01')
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
  WHERE dt = '2026-11-01'
) t
WHERE rn = 1
  AND user_id IS NOT NULL
  AND item_id IS NOT NULL
  AND event_type IN ('expose','click','like','fav','comment')
""")

spark.sql("""
SELECT 
    count(*) AS total_rows,
    count(DISTINCT event_id) AS unique_event_rows
FROM dw.dwd_event_detail 
WHERE dt='2026-11-01'
""").show()
spark.sql("SELECT count(*) as ods_total FROM dw.ods_event_log WHERE dt='2026-11-01'").show()


# COMMAND ----------

# DBTITLE 1,DWS用户与内容行为日汇总
#用户日汇总
spark.sql("""
INSERT OVERWRITE TABLE dw.dws_user_day PARTITION (dt = '2026-11-01')
SELECT
  user_id,
  SUM(CASE WHEN event_type = 'expose' THEN 1 ELSE 0 END) AS expose_cnt,
  SUM(CASE WHEN event_type = 'click'  THEN 1 ELSE 0 END) AS click_cnt,
  SUM(CASE WHEN event_type IN ('like','fav','comment') THEN 1 ELSE 0 END) AS engage_cnt,
  COUNT(item_id) AS touch_item_cnt,
  ROUND(AVG(CASE WHEN event_type = 'click' THEN stay_ms END) / 1000, 2) AS avg_stay_sec,
  MAX(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS is_active
FROM dw.dwd_event_detail
WHERE dt = '2026-11-01'
GROUP BY user_id
""")
#内容日汇总
spark.sql("""
INSERT OVERWRITE TABLE dw.dws_item_day PARTITION (dt = '2026-11-01')
SELECT
  item_id,
  COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END) AS expose_uv,
  COUNT(DISTINCT CASE WHEN event_type = 'click'  THEN user_id END) AS click_uv,
  COUNT(DISTINCT CASE WHEN event_type IN ('like','fav','comment') THEN user_id END) AS engage_uv,
  ROUND(COUNT(DISTINCT CASE WHEN event_type = 'click' THEN user_id END)
        / NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END), 0), 4) AS ctr,
  ROUND(AVG(CASE WHEN event_type = 'click' THEN stay_ms END) / 1000, 2) AS avg_stay_sec
FROM dw.dwd_event_detail
WHERE dt = '2026-11-01'
GROUP BY item_id
""")

# COMMAND ----------

# DBTITLE 1,ADS表
#转化漏斗表workspace.dw.ads_funnel_day
spark.sql("""
INSERT OVERWRITE TABLE dw.ads_funnel_day (step_no, step_name, uv, conv_rate, dt)
WITH s AS (
    SELECT
        COUNT(DISTINCT CASE WHEN event_type = 'expose' THEN user_id END) AS s1,
        COUNT(DISTINCT CASE WHEN event_type = 'click'  THEN user_id END) AS s2,
        COUNT(DISTINCT CASE WHEN event_type IN ('like','fav','comment') THEN user_id END) AS s3
    FROM dw.dwd_event_detail
    WHERE dt = '2026-11-01'
)
SELECT 
    CAST(1 AS INT) AS step_no,
    '曝光' AS step_name,
    CAST(s1 AS BIGINT) AS uv,
    CAST(1.0 AS DOUBLE) AS conv_rate,
    '2026-11-01' AS dt
FROM s
UNION ALL
SELECT 2, '点击', CAST(s2 AS BIGINT), CAST(ROUND(s2 / NULLIF(s1,0), 4) AS DOUBLE), '2026-11-01' FROM s
UNION ALL
SELECT 3, '互动', CAST(s3 AS BIGINT), CAST(ROUND(s3 / NULLIF(s2,0), 4) AS DOUBLE), '2026-11-01' FROM s
UNION ALL
SELECT 4, '曝光到互动转化', CAST(s3 AS BIGINT), CAST(ROUND(s3 / NULLIF(s1,0), 4) AS DOUBLE), '2026-11-01' FROM s
""")

#用户分层表
spark.sql("""
INSERT OVERWRITE TABLE dw.ads_user_segment (segment, user_cnt, user_ratio, avg_click, dt)
SELECT
    segment,
    CAST(COUNT(*) AS BIGINT) AS user_cnt,
    CAST(ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS DOUBLE) AS user_ratio,
    CAST(ROUND(AVG(click_cnt), 1) AS DOUBLE) AS avg_click,
    '2026-11-01' AS dt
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
    WHERE dt = '2026-11-01'
) t
GROUP BY segment
""")



# COMMAND ----------

# DBTITLE 1,转化漏斗
# MAGIC %sql
# MAGIC
# MAGIC --转化漏斗
# MAGIC
# MAGIC SELECT
# MAGIC     CONCAT(step_no, '. ', step_name) AS step_label,
# MAGIC     step_no,
# MAGIC     step_name,
# MAGIC     uv,
# MAGIC     conv_rate
# MAGIC FROM dw.ads_funnel_day
# MAGIC WHERE dt = '2026-11-01'
# MAGIC   AND step_no <= 3
# MAGIC ORDER BY step_no
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,用户分层
# MAGIC %sql
# MAGIC --用户分层
# MAGIC
# MAGIC SELECT
# MAGIC     segment AS `用户分层`,
# MAGIC     user_cnt AS `用户数`,
# MAGIC     user_ratio AS `占比`,
# MAGIC     avg_click AS `人均点击次数`
# MAGIC FROM dw.ads_user_segment
# MAGIC WHERE dt = '2026-11-01'
# MAGIC ORDER BY user_cnt DESC

# COMMAND ----------

# DBTITLE 1,制造数据异常
for d in ["2026-10-26","2026-10-27","2026-10-28","2026-10-29","2026-10-30"]:
    (df.withColumn("dt", F.lit(d))
       .withColumn("event_time", F.regexp_replace("event_time", "2026-11-01", d))
       .write.mode("append").saveAsTable("dw.ods_event_log"))

# 只写入 60% 的行，制造一次 -40% 的波动
(df.filter(F.col("id") % 10 < 6)
   .withColumn("dt", F.lit("2026-10-31"))
   .withColumn("event_time", F.regexp_replace("event_time", "2026-11-01", "2026-10-31"))
   .write.mode("append").saveAsTable("dw.ods_event_log"))

# COMMAND ----------

# DBTITLE 1,数据校验
import pandas as pd

DT = "2026-11-01"
report = []

def add(item, expect, actual, ok, note=""):
    report.append({"检查项": item, "预期": expect, "实际": actual,
                   "结论": "通过" if ok else "异常", "说明": note})

# 1 接入行数波动（逐日比对中位数，避免异常值把基准带偏）
daily = spark.sql("""
  SELECT dt, count(*) AS c FROM dw.ods_event_log
  WHERE dt BETWEEN '2026-10-26' AND '2026-11-01'
  GROUP BY dt ORDER BY dt
""").toPandas()
med = daily.c.median()
daily["dev"] = (daily.c - med).abs() / med
bad = daily.loc[daily.dev > 0.3, "dt"].tolist()
add("接入行数波动", "各日偏离中位数 < 30%",
    "异常日: " + (", ".join(bad) if bad else "无"),
    len(bad) == 0,
    f"中位数 {int(med)} 行，最大偏离 {daily.dev.max():.1%}")

# 2 明细主键唯一
dup = spark.sql(f"""
  SELECT count(*) - count(DISTINCT event_id) AS d
  FROM dw.dwd_event_detail WHERE dt='{DT}'
""").first()["d"]
add("明细主键唯一", "重复行 = 0", str(dup), dup == 0)

# 3 关键字段空值率
nr = spark.sql(f"""
  SELECT ROUND(AVG(CASE WHEN stay_ms IS NULL THEN 1 ELSE 0 END), 4) AS r
  FROM dw.dwd_event_detail WHERE dt='{DT}'
""").first()["r"]
add("停留时长空值率", "< 5%", f"{nr:.2%}", nr < 0.05, "超阈值需回查采集端")

# 4 枚举值域
bad = spark.sql(f"""
  SELECT count(*) AS c FROM dw.dwd_event_detail
  WHERE dt='{DT}' AND event_type NOT IN ('expose','click','like','fav','comment')
""").first()["c"]
add("行为类型值域", "越界记录 = 0", str(bad), bad == 0)

# 5 层间对账：明细行数 应等于 汇总层三类计数之和
dwd_n = spark.sql(f"SELECT count(*) c FROM dw.dwd_event_detail WHERE dt='{DT}'").first()["c"]
dws_n = spark.sql(f"""
  SELECT SUM(expose_cnt + click_cnt + engage_cnt) s
  FROM dw.dws_user_day WHERE dt='{DT}'
""").first()["s"]
add("明细与用户汇总对账", "两值相等", f"{dwd_n} / {dws_n}", dwd_n == dws_n)

rep = pd.DataFrame(report)
display(rep)

# COMMAND ----------

# DBTITLE 1,数据倾斜
# 清理旧 skew 数据
spark.sql("DELETE FROM dw.dwd_event_detail WHERE dt='2026-11-01' AND user_id=888888")

# 注入 1000 万行同一用户热点
spark.sql("""
INSERT INTO dw.dwd_event_detail PARTITION (dt='2026-11-01')
SELECT concat('skew_', id) AS event_id,
       888888 AS user_id,
       (id % 2000 + 1) AS item_id,
       'click' AS event_type,
       to_timestamp('2026-11-01 10:00:00') AS event_ts,
       'feed' AS page,
       5000 AS stay_ms,
       'ios' AS device
FROM range(0, 10000000)
""")



# COMMAND ----------

# DBTITLE 1,倾斜版耗时
import time
t0 = time.time()
spark.sql("""
INSERT OVERWRITE TABLE dw.dws_user_day PARTITION (dt = '2026-11-01')
SELECT user_id,
  SUM(CASE WHEN event_type='expose' THEN 1 ELSE 0 END),
  SUM(CASE WHEN event_type='click'  THEN 1 ELSE 0 END),
  SUM(CASE WHEN event_type IN ('like','fav','comment') THEN 1 ELSE 0 END),
  COUNT(DISTINCT item_id),
  ROUND(AVG(CASE WHEN event_type='click' THEN stay_ms END)/1000, 2),
  MAX(CASE WHEN event_type='click' THEN 1 ELSE 0 END)
FROM dw.dwd_event_detail WHERE dt='2026-11-01'
GROUP BY user_id
""")
print("倾斜版耗时", round(time.time() - t0, 1), "秒")

# COMMAND ----------

# DBTITLE 1,加盐版耗时
t0 = time.time()
spark.sql("""
WITH stage1 AS (
  SELECT user_id,
         CAST(pmod(hash(event_id), 16) AS INT) AS salt,
         SUM(CASE WHEN event_type='expose' THEN 1 ELSE 0 END) AS expose_cnt,
         SUM(CASE WHEN event_type='click'  THEN 1 ELSE 0 END) AS click_cnt,
         SUM(CASE WHEN event_type IN ('like','fav','comment') THEN 1 ELSE 0 END) AS engage_cnt,
         COUNT(item_id) AS touch_item_cnt,
         SUM(CASE WHEN event_type='click' THEN stay_ms END) AS stay_sum,
         MAX(CASE WHEN event_type='click' THEN 1 ELSE 0 END) AS is_active
  FROM dw.dwd_event_detail
  WHERE dt = '2026-11-01'
  GROUP BY user_id, CAST(pmod(hash(event_id), 16) AS INT)
)
INSERT OVERWRITE TABLE dw.dws_user_day PARTITION (dt = '2026-11-01')
SELECT user_id,
       SUM(expose_cnt), SUM(click_cnt), SUM(engage_cnt),
       SUM(touch_item_cnt),
       ROUND(SUM(stay_sum) / 1000 / NULLIF(SUM(click_cnt), 0), 2),
       MAX(is_active)
FROM stage1
GROUP BY user_id
""")
print("加盐版耗时", round(time.time() - t0, 1), "秒")

# COMMAND ----------

# DBTITLE 1,恢复数据
# 删除 1000 万行测试数据
spark.sql("DELETE FROM dw.dwd_event_detail WHERE dt='2026-11-01' AND user_id=888888")

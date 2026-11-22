-- ============================================================
-- 内容平台埋点离线数仓 · 建表语句
-- 引擎：Databricks / Spark SQL（Delta Lake）
-- 约定：所有表按 dt（yyyy-MM-dd）做天级分区
-- ============================================================

CREATE DATABASE IF NOT EXISTS dw COMMENT '内容平台埋点数仓';

-- ----------------------------
-- ODS：原始埋点层
-- 说明：实际由 saveAsTable 生成，dt 作为普通列保留来源日期；
--      如需天级分区，可改写为 PARTITIONED BY (dt)。
-- ----------------------------
CREATE TABLE IF NOT EXISTS dw.ods_event_log (
    id         BIGINT COMMENT '自增序号',
    event_type STRING COMMENT '行为类型：expose/click/like/fav/comment',
    user_id    BIGINT COMMENT '用户ID',
    item_id    BIGINT COMMENT '内容ID',
    event_time STRING COMMENT '事件时间字符串，未做类型转换',
    page       STRING COMMENT '页面来源：feed/detail',
    stay_ms    BIGINT COMMENT '停留毫秒，保留原始值',
    device     STRING COMMENT '设备类型：ios/android',
    dt         STRING COMMENT '来源日期'
)
USING PARQUET
COMMENT '原始埋点日志，不做任何清洗';

-- ----------------------------
-- DWD：清洗明细层
-- ----------------------------
CREATE TABLE IF NOT EXISTS dw.dwd_event_detail (
    event_id   STRING    COMMENT '行为唯一ID，由业务主键拼接',
    user_id    BIGINT    COMMENT '用户ID',
    item_id    BIGINT    COMMENT '内容ID',
    event_type STRING    COMMENT '行为类型：expose/click/like/fav/comment',
    event_ts   TIMESTAMP COMMENT '事件发生时间',
    page       STRING    COMMENT '页面来源',
    stay_ms    BIGINT    COMMENT '停留毫秒，越界值置空',
    device     STRING    COMMENT '设备类型：ios/android/unknown'
)
USING DELTA
PARTITIONED BY (dt STRING COMMENT '日期分区')
COMMENT '清洗后的行为明细，一次行为一行';

-- ----------------------------
-- DWS：汇总层（用户日 / 内容日）
-- ----------------------------
CREATE TABLE IF NOT EXISTS dw.dws_user_day (
    user_id        BIGINT COMMENT '用户ID',
    expose_cnt     BIGINT COMMENT '曝光次数',
    click_cnt      BIGINT COMMENT '点击次数',
    engage_cnt     BIGINT COMMENT '互动次数（赞/藏/评）',
    touch_item_cnt BIGINT COMMENT '当日触达内容次数，含重复',
    avg_stay_sec   DOUBLE COMMENT '点击后的平均停留秒数',
    is_active      BIGINT COMMENT '当日是否有有效点击：1/0'
)
USING PARQUET
PARTITIONED BY (dt STRING COMMENT '日期分区')
COMMENT '用户日粒度汇总';

CREATE TABLE IF NOT EXISTS dw.dws_item_day (
    item_id      BIGINT COMMENT '内容ID',
    expose_uv    BIGINT COMMENT '曝光去重人数',
    click_uv     BIGINT COMMENT '点击去重人数',
    engage_uv    BIGINT COMMENT '互动去重人数',
    ctr          DOUBLE COMMENT '点击率 = click_uv / expose_uv',
    avg_stay_sec DOUBLE COMMENT '点击后平均停留秒数'
)
USING DELTA
PARTITIONED BY (dt STRING COMMENT '日期分区')
COMMENT '内容日粒度汇总';

-- ----------------------------
-- ADS：应用指标层
-- ----------------------------
CREATE TABLE IF NOT EXISTS dw.ads_funnel_day (
    step_no   INT    COMMENT '漏斗步骤序号',
    step_name STRING COMMENT '步骤名称',
    uv        BIGINT COMMENT '该步骤去重人数',
    conv_rate DOUBLE COMMENT '相对上一步或首步的转化率'
)
USING DELTA
PARTITIONED BY (dt STRING COMMENT '日期分区')
COMMENT '日粒度内容消费转化漏斗';

CREATE TABLE IF NOT EXISTS dw.ads_user_segment (
    segment    STRING COMMENT '用户分层名称',
    user_cnt   BIGINT COMMENT '该层人数',
    user_ratio DOUBLE COMMENT '该层占比',
    avg_click  DOUBLE COMMENT '该层人均点击次数'
)
USING DELTA
PARTITIONED BY (dt STRING COMMENT '日期分区')
COMMENT '日粒度用户分层结果';

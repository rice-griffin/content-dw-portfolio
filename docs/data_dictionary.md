# 字段说明

## ODS · `ods_event_log`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| id | BIGINT | 自增序号，数据生成用 |
| event_type | STRING | 行为类型：expose / click / like / fav / comment |
| user_id | BIGINT | 用户 ID，1 ~ 50,000 |
| item_id | BIGINT | 内容 ID，1 ~ 2,000 |
| event_time | STRING | 事件时间，字符串格式 `yyyy-MM-dd HH:mm:ss` |
| page | STRING | 页面来源：feed / detail |
| stay_ms | BIGINT | 停留毫秒，原始值（含越界脏值） |
| device | STRING | 设备：ios / android |
| dt | STRING | 来源日期，用于分区查询 |

## DWD · `dwd_event_detail`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| event_id | STRING | `user_id + item_id + event_type + event_time` 拼接，业务主键 |
| user_id | BIGINT | 用户 ID，非空 |
| item_id | BIGINT | 内容 ID，非空 |
| event_type | STRING | 收敛到 5 类合法行为 |
| event_ts | TIMESTAMP | 由 `event_time` 转换而来 |
| page | STRING | 页面来源 |
| stay_ms | BIGINT | 0 < 值 ≤ 1,800,000 保留，否则置空 |
| device | STRING | 仅保留 ios / android，其余归为 unknown |
| dt | STRING | 分区日期 |

**清洗规则**：按 `user_id + item_id + event_type + event_time` 用 `ROW_NUMBER()` 去重只留首条；
`stay_ms` 越界置空但不删行；`device` 枚举收敛；`event_type` 过滤非法值。

## DWS · `dws_user_day`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| user_id | BIGINT | 用户 ID |
| expose_cnt | BIGINT | 当日曝光次数 |
| click_cnt | BIGINT | 当日点击次数 |
| engage_cnt | BIGINT | 当日互动次数（like + fav + comment） |
| touch_item_cnt | BIGINT | 当日触达内容次数，含重复 |
| avg_stay_sec | DOUBLE | 点击后平均停留秒数，`AVG(stay_ms)/1000` |
| is_active | BIGINT | 当日是否有点击：1 / 0 |

## DWS · `dws_item_day`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| item_id | BIGINT | 内容 ID |
| expose_uv | BIGINT | 曝光去重人数 |
| click_uv | BIGINT | 点击去重人数 |
| engage_uv | BIGINT | 互动去重人数 |
| ctr | DOUBLE | 点击率 = click_uv / expose_uv |
| avg_stay_sec | DOUBLE | 点击后平均停留秒数 |

## ADS · `ads_funnel_day`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| step_no | INT | 步骤序号 1~4 |
| step_name | STRING | 曝光 / 点击 / 互动 / 曝光到互动转化 |
| uv | BIGINT | 该步骤去重人数 |
| conv_rate | DOUBLE | 相对上一步（首步恒为 1.0）的转化率 |

## ADS · `ads_user_segment`

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| segment | STRING | 深度互动（engage ≥ 3）/ 轻互动（engage ≥ 1）/ 只看不互动（click ≥ 1）/ 无效曝光 |
| user_cnt | BIGINT | 该层人数 |
| user_ratio | DOUBLE | 该层占比 = 人数 / 总人数 |
| avg_click | DOUBLE | 该层人均点击次数 |

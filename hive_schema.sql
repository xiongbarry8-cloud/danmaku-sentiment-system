-- ============================================================
-- Hive 离线数仓 DDL — 实时弹幕情感分析与运营监控系统
-- ============================================================
-- 注意: 本系统使用模拟 Hive（PyArrow + Parquet），以下 DDL
-- 用于目录结构约定，实际数据由 hive_writer.py 按分区写入。

-- ==================== ODS 贴源层 ====================
-- 原始弹幕数据，与 Kafka 消息格式一致
CREATE EXTERNAL TABLE IF NOT EXISTS danmaku_ods.ods_danmaku (
    user        STRING  COMMENT '用户名',
    text        STRING  COMMENT '弹幕原文',
    time        BIGINT  COMMENT '原始时间戳（毫秒）',
    ts          DOUBLE  COMMENT '标准时间戳（秒）'
)
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd')
STORED AS PARQUET
LOCATION 'hive_warehouse/danmaku_ods.db/ods_danmaku';

-- ==================== DWD 明细层 ====================
-- 清洗 + 情感分析后的弹幕明细
CREATE EXTERNAL TABLE IF NOT EXISTS danmaku_dwd.dwd_danmaku_clean (
    user            STRING  COMMENT '用户名',
    text            STRING  COMMENT '弹幕原文（已清洗）',
    ts              DOUBLE  COMMENT '时间戳（秒）',
    sentiment_score DOUBLE  COMMENT '情感正向得分 [0,1]',
    sentiment_label STRING  COMMENT '情感标签: 积极/中性/消极',
    keywords        STRING  COMMENT '分词关键词，逗号分隔'
)
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd')
STORED AS PARQUET
LOCATION 'hive_warehouse/danmaku_dwd.db/dwd_danmaku_clean';

-- ==================== DWS 汇总层 ====================
-- 10 分钟粒度聚合
CREATE EXTERNAL TABLE IF NOT EXISTS danmaku_dws.dws_sentiment_10min (
    window_start    BIGINT  COMMENT '窗口起始时间戳',
    window_end      BIGINT  COMMENT '窗口结束时间戳',
    total_count     INT     COMMENT '弹幕总数',
    pos_ratio       DOUBLE  COMMENT '正面占比',
    neg_ratio       DOUBLE  COMMENT '负面占比',
    neu_ratio       DOUBLE  COMMENT '中性占比',
    avg_sentiment   DOUBLE  COMMENT '平均情感得分',
    active_users    INT     COMMENT '活跃用户数',
    top_keywords    STRING  COMMENT 'Top 关键词 JSON'
)
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd')
STORED AS PARQUET
LOCATION 'hive_warehouse/danmaku_dws.db/dws_sentiment_10min';

-- ==================== ADS 应用层 ====================
-- 每日关键词排行榜
CREATE EXTERNAL TABLE IF NOT EXISTS danmaku_ads.ads_keyword_daily (
    keyword         STRING  COMMENT '关键词',
    frequency       INT     COMMENT '日总词频',
    sentiment_avg   DOUBLE  COMMENT '平均情感得分',
    rank            INT     COMMENT '排名'
)
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd')
STORED AS PARQUET
LOCATION 'hive_warehouse/danmaku_ads.db/ads_keyword_daily';

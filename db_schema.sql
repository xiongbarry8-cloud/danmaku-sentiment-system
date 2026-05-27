-- ============================================================
-- MySQL 建表 — 实时弹幕情感分析与运营监控系统
-- ============================================================

CREATE DATABASE IF NOT EXISTS danmaku_db
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE danmaku_db;

-- -------------------- 弹幕明细表 --------------------
CREATE TABLE IF NOT EXISTS danmaku_detail (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    ts          DOUBLE       NOT NULL COMMENT '弹幕时间戳 (Unix seconds)',
    user        VARCHAR(128) NOT NULL DEFAULT '匿名' COMMENT '用户名',
    text        TEXT         NOT NULL COMMENT '弹幕原文',
    sentiment_score  DOUBLE  NOT NULL DEFAULT 0.5 COMMENT '情感正向得分 [0,1]',
    sentiment_label  VARCHAR(16) NOT NULL DEFAULT '中性' COMMENT '情感标签: 积极/中性/消极',
    keywords    TEXT         COMMENT '分词结果，逗号分隔',
    created_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间',
    INDEX idx_ts (ts),
    INDEX idx_sentiment (sentiment_label, ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  COMMENT='弹幕明细';

-- -------------------- 窗口统计指标表 --------------------
CREATE TABLE IF NOT EXISTS sentiment_metrics (
    id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    window_start  DOUBLE    NOT NULL COMMENT '窗口起始时间戳',
    window_end    DOUBLE    NOT NULL COMMENT '窗口结束时间戳',
    total_count   INT       NOT NULL DEFAULT 0 COMMENT '窗口内弹幕总数',
    pos_ratio     DOUBLE    NOT NULL DEFAULT 0.0 COMMENT '正面情绪占比',
    neg_ratio     DOUBLE    NOT NULL DEFAULT 0.0 COMMENT '负面情绪占比',
    neu_ratio     DOUBLE    NOT NULL DEFAULT 0.0 COMMENT '中性情绪占比',
    avg_sentiment DOUBLE    NOT NULL DEFAULT 0.5 COMMENT '平均情感得分',
    active_users  INT       NOT NULL DEFAULT 0 COMMENT '活跃用户数',
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_window (window_start, window_end),
    INDEX idx_window_start (window_start DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  COMMENT='窗口情感指标汇总';

-- -------------------- 关键词统计表 --------------------
CREATE TABLE IF NOT EXISTS keyword_stats (
    id             BIGINT AUTO_INCREMENT PRIMARY KEY,
    window_start   DOUBLE    NOT NULL COMMENT '窗口起始时间戳',
    keyword        VARCHAR(64) NOT NULL COMMENT '关键词',
    frequency      INT       NOT NULL DEFAULT 0 COMMENT '词频',
    sentiment_avg  DOUBLE    NOT NULL DEFAULT 0.5 COMMENT '该词相关弹幕的平均情感',
    created_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_win_kw (window_start, keyword),
    INDEX idx_window (window_start DESC),
    INDEX idx_freq (frequency DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  COMMENT='关键词统计';

-- -------------------- 预警记录表 --------------------
CREATE TABLE IF NOT EXISTS alert_log (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    alert_time  DOUBLE    NOT NULL COMMENT '告警时间戳',
    metric      VARCHAR(64) NOT NULL COMMENT '触发指标名称',
    value       DOUBLE    NOT NULL COMMENT '指标值',
    threshold   DOUBLE    NOT NULL COMMENT '阈值',
    message     TEXT      NOT NULL COMMENT '告警消息',
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_alert_time (alert_time DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
  COMMENT='预警记录';

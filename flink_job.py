# ============================================================
# PyFlink 流处理作业 — 课程报告核心
# 数据链: Kafka → 清洗 → 分词 → 情感分析 → 窗口聚合 → MySQL + Hive + Alert
# ============================================================
#
# 使用方式:
#   python flink_job.py
#
# 前置条件:
#   1. Java 8/11 已安装
#   2. Kafka + MySQL 已通过 docker-compose 启动
#   3. pip install apache-flink apache-flink-libraries
#
# ============================================================
import json
import logging

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import (
    EnvironmentSettings,
    StreamTableEnvironment,
    TableEnvironment,
    DataTypes,
)
from pyflink.table.udf import udf, ScalarFunction
from pyflink.table.expressions import col, lit

import config

logger = logging.getLogger(__name__)

# ============================================================
# 1. 环境初始化
# ============================================================
def create_table_env():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.enable_checkpointing(10000)

    settings = EnvironmentSettings.new_instance() \
        .in_streaming_mode() \
        .use_blink_planner() \
        .build()

    t_env = StreamTableEnvironment.create(env)
    return t_env, env


# ============================================================
# 2. UDF 定义
# ============================================================

# --- jieba 分词 UDF ---
@udf(input_types=[DataTypes.STRING()], result_type=DataTypes.STRING())
def jieba_tokenize(text):
    if not text:
        return ""
    try:
        import jieba
        tokens = jieba.lcut(text.strip())
        return ",".join(tokens)
    except Exception:
        import re
        tokens = re.findall(r"[\u4e00-\u9fff]+", text.strip())
        return ",".join(tokens)


# --- 停用词过滤 UDF ---
STOPWORDS_FLINK = {
    "就是", "这个", "那个", "然后", "你们", "我们", "他们",
    "真的", "现在", "感觉", "哈哈哈", "哈哈哈哈", "主播", "直播",
    "一下", "不是", "没有", "可以", "还是", "什么", "怎么",
    "今天", "一个", "一下子",
}


@udf(input_types=[DataTypes.STRING()], result_type=DataTypes.STRING())
def filter_stopwords(tokens_str):
    if not tokens_str:
        return ""
    filtered = []
    for token in tokens_str.split(","):
        token = token.strip().lower()
        if len(token) < 2:
            continue
        if token.isdigit():
            continue
        if token in STOPWORDS_FLINK:
            continue
        filtered.append(token)
    return ",".join(filtered)


# --- 情感分析 UDF ---
def _load_sentiment_model():
    try:
        from transformers import pipeline
        return pipeline(
            "sentiment-analysis",
            model=config.SENTIMENT_MODEL_NAME,
            tokenizer=config.TOKENIZER_NAME,
            framework="pt",
            device=-1,
        )
    except Exception:
        return None


_sent_model = _load_sentiment_model()

POSITIVE_HINTS = {"POSITIVE", "LABEL_1", "POS", "1", "正", "积极"}
NEGATIVE_HINTS = {"NEGATIVE", "LABEL_0", "NEG", "0", "负", "消极"}


def _model_sentiment(text):
    """使用 RoBERTa 模型做情感分析，返回 (score, label)"""
    if _sent_model is None:
        return _rule_sentiment(text)

    try:
        result = _sent_model(text, truncation=True, max_length=128)[0]
        label = str(result.get("label", "")).strip().upper()
        score = float(result.get("score", 0.5))

        if label in POSITIVE_HINTS:
            return score, "积极"
        elif label in NEGATIVE_HINTS:
            return 1.0 - score, "消极"
        else:
            return score, "中性"
    except Exception:
        return _rule_sentiment(text)


POSITIVE_WORDS = {"好", "喜欢", "开心", "快乐", "牛", "厉害", "赞", "棒", "可爱", "支持", "优秀", "哈哈", "爱"}
NEGATIVE_WORDS = {"差", "讨厌", "难受", "无聊", "垃圾", "烦", "生气", "失望", "哭", "尴尬", "糟糕"}


def _rule_sentiment(text):
    """规则情感分析回退"""
    lowered = text.lower()
    pos = sum(1 for w in POSITIVE_WORDS if w in lowered)
    neg = sum(1 for w in NEGATIVE_WORDS if w in lowered)
    score = (pos + 1) / (pos + neg + 2)
    if score >= 0.6:
        label = "积极"
    elif score <= 0.4:
        label = "消极"
    else:
        label = "中性"
    return score, label


@udf(input_types=[DataTypes.STRING()], result_type=DataTypes.ROW([
    DataTypes.FIELD("score", DataTypes.DOUBLE()),
    DataTypes.FIELD("label", DataTypes.STRING()),
]))
def analyze_sentiment_flink(text):
    """情感分析，返回 Row(score, label)"""
    if not text or not text.strip():
        return (0.5, "中性")
    score, label = _model_sentiment(text.strip())
    return (round(float(score), 4), label)


# ============================================================
# 3. Kafka Source 表定义
# ============================================================
def register_kafka_source(t_env):
    t_env.execute_sql(f"""
        CREATE TABLE danmaku_source (
            user   STRING,
            text   STRING,
            `time` BIGINT,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{config.KAFKA_TOPIC_RAW}',
            'properties.bootstrap.servers' = '{config.KAFKA_BOOTSTRAP_SERVERS}',
            'properties.group.id' = '{config.KAFKA_CONSUMER_GROUP}-flink',
            'format' = 'json',
            'scan.startup.mode' = 'latest-offset',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)
    logger.info("Kafka Source 表已注册")


# ============================================================
# 4. MySQL / Hive Sink 定义
# ============================================================
def register_mysql_sinks(t_env):
    # 弹幕明细 Sink
    t_env.execute_sql(f"""
        CREATE TABLE mysql_danmaku_detail (
            ts              DOUBLE,
            user            STRING,
            text            STRING,
            sentiment_score DOUBLE,
            sentiment_label STRING,
            keywords        STRING
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:mysql://{config.MYSQL_HOST}:{config.MYSQL_PORT}/{config.MYSQL_DATABASE}',
            'table-name' = 'danmaku_detail',
            'username' = '{config.MYSQL_USER}',
            'password' = '{config.MYSQL_PASSWORD}',
            'driver' = 'com.mysql.cj.jdbc.Driver'
        )
    """)

    # 情感指标 Sink
    t_env.execute_sql(f"""
        CREATE TABLE mysql_sentiment_metrics (
            window_start  DOUBLE,
            window_end    DOUBLE,
            total_count   INT,
            pos_ratio     DOUBLE,
            neg_ratio     DOUBLE,
            neu_ratio     DOUBLE,
            avg_sentiment DOUBLE,
            active_users  INT
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:mysql://{config.MYSQL_HOST}:{config.MYSQL_PORT}/{config.MYSQL_DATABASE}',
            'table-name' = 'sentiment_metrics',
            'username' = '{config.MYSQL_USER}',
            'password' = '{config.MYSQL_PASSWORD}',
            'driver' = 'com.mysql.cj.jdbc.Driver'
        )
    """)

    # 关键词统计 Sink
    t_env.execute_sql(f"""
        CREATE TABLE mysql_keyword_stats (
            window_start  DOUBLE,
            keyword       STRING,
            frequency     INT,
            sentiment_avg DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:mysql://{config.MYSQL_HOST}:{config.MYSQL_PORT}/{config.MYSQL_DATABASE}',
            'table-name' = 'keyword_stats',
            'username' = '{config.MYSQL_USER}',
            'password' = '{config.MYSQL_PASSWORD}',
            'driver' = 'com.mysql.cj.jdbc.Driver'
        )
    """)

    logger.info("MySQL Sink 表已注册")


# ============================================================
# 5. 注册 UDF 到 TableEnvironment
# ============================================================
def register_udfs(t_env):
    t_env.create_temporary_system_function("jieba_tokenize", jieba_tokenize)
    t_env.create_temporary_system_function("filter_stopwords", filter_stopwords)
    t_env.create_temporary_system_function("analyze_sentiment_flink", analyze_sentiment_flink)
    logger.info("UDF 已注册")


# ============================================================
# 6. 流处理逻辑 (SQL 链式)
# ============================================================
def build_pipeline(t_env):
    # -- 步骤 1: 清洗 --
    t_env.execute_sql("""
        CREATE VIEW danmaku_clean AS
        SELECT
            user,
            text,
            CAST(`time` / 1000.0 AS DOUBLE) AS ts,
            jieba_tokenize(text) AS tokens_raw
        FROM danmaku_source
        WHERE text IS NOT NULL
          AND TRIM(text) <> ''
          AND CHAR_LENGTH(TRIM(text)) > 1
    """)

    # -- 步骤 2: 分词 + 停用词过滤 --
    t_env.execute_sql("""
        CREATE VIEW danmaku_tokenized AS
        SELECT
            user,
            text,
            ts,
            filter_stopwords(tokens_raw) AS keywords,
            analyze_sentiment_flink(text) AS sentiment
        FROM danmaku_clean
    """)

    # -- 步骤 3: 情感分析结果拆列 --
    t_env.execute_sql("""
        CREATE VIEW danmaku_enriched AS
        SELECT
            user,
            text,
            ts,
            keywords,
            sentiment.score AS sentiment_score,
            sentiment.label AS sentiment_label
        FROM danmaku_tokenized
    """)

    # -- 步骤 4: 写入弹幕明细到 MySQL --
    t_env.execute_sql("""
        INSERT INTO mysql_danmaku_detail
        SELECT
            ts,
            user,
            text,
            sentiment_score,
            sentiment_label,
            keywords
        FROM danmaku_enriched
    """)

    # -- 步骤 5: 30s 滚动窗口聚合 --
    t_env.execute_sql(f"""
        CREATE VIEW sentiment_windowed AS
        SELECT
            TUMBLE_START(TO_TIMESTAMP(FROM_UNIXTIME(CAST(ts AS BIGINT))),
                         INTERVAL '{config.WINDOW_SECONDS}' SECOND) AS win_start,
            TUMBLE_END(TO_TIMESTAMP(FROM_UNIXTIME(CAST(ts AS BIGINT))),
                       INTERVAL '{config.WINDOW_SECONDS}' SECOND) AS win_end,
            COUNT(*) AS total_count,
            CAST(SUM(CASE WHEN sentiment_label = '积极' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS pos_ratio,
            CAST(SUM(CASE WHEN sentiment_label = '消极' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS neg_ratio,
            CAST(SUM(CASE WHEN sentiment_label = '中性' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS neu_ratio,
            AVG(sentiment_score) AS avg_sentiment,
            COUNT(DISTINCT user) AS active_users
        FROM danmaku_enriched
        GROUP BY TUMBLE(TO_TIMESTAMP(FROM_UNIXTIME(CAST(ts AS BIGINT))),
                        INTERVAL '{config.WINDOW_SECONDS}' SECOND)
    """)

    # -- 步骤 6: 写入情感指标到 MySQL --
    t_env.execute_sql("""
        INSERT INTO mysql_sentiment_metrics
        SELECT
            CAST(UNIX_TIMESTAMP(win_start) AS DOUBLE) AS window_start,
            CAST(UNIX_TIMESTAMP(win_end) AS DOUBLE) AS window_end,
            total_count,
            pos_ratio,
            neg_ratio,
            neu_ratio,
            avg_sentiment,
            active_users
        FROM sentiment_windowed
    """)


# ============================================================
# 7. 主入口
# ============================================================
def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logger.info("========== PyFlink 流处理作业启动 ==========")

    t_env, env = create_table_env()
    register_udfs(t_env)
    register_kafka_source(t_env)
    register_mysql_sinks(t_env)
    build_pipeline(t_env)

    logger.info(">>> Flink Job 已提交，开始执行...")
    env.execute("danmaku-sentiment-flink-job")


if __name__ == "__main__":
    main()

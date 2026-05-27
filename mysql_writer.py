# ============================================================
# MySQL 操作封装 — 连接池 + 批量写入 + 查询接口
# ============================================================
import logging
import pymysql
from dbutils.pooled_db import PooledDB
import config

logger = logging.getLogger(__name__)

# -------------------- 连接池 --------------------
_pool = None


def _get_pool():
    global _pool
    if _pool is None:
        _pool = PooledDB(
            creator=pymysql,
            maxconnections=10,
            mincached=2,
            maxcached=5,
            blocking=True,
            host=config.MYSQL_HOST,
            port=config.MYSQL_PORT,
            user=config.MYSQL_USER,
            password=config.MYSQL_PASSWORD,
            database=config.MYSQL_DATABASE,
            charset=config.MYSQL_CHARSET,
            cursorclass=pymysql.cursors.DictCursor,
        )
    return _pool


def get_connection():
    return _get_pool().connection()


# -------------------- 批量插入：弹幕明细 --------------------
def insert_danmaku_batch(rows):
    """rows: list of dict {ts, user, text, sentiment_score, sentiment_label, keywords}"""
    if not rows:
        return 0

    sql = """
        INSERT INTO danmaku_detail
            (ts, user, text, sentiment_score, sentiment_label, keywords)
        VALUES (%(ts)s, %(user)s, %(text)s, %(sentiment_score)s, %(sentiment_label)s, %(keywords)s)
    """
    return _execute_batch(sql, rows)


# -------------------- 批量插入/更新：情感指标 --------------------
def upsert_sentiment_metrics(rows):
    """
    rows: list of dict {
        window_start, window_end, total_count,
        pos_ratio, neg_ratio, neu_ratio, avg_sentiment, active_users
    }
    """
    if not rows:
        return 0

    sql = """
        INSERT INTO sentiment_metrics
            (window_start, window_end, total_count, pos_ratio, neg_ratio, neu_ratio, avg_sentiment, active_users)
        VALUES (%(window_start)s, %(window_end)s, %(total_count)s,
                %(pos_ratio)s, %(neg_ratio)s, %(neu_ratio)s, %(avg_sentiment)s, %(active_users)s)
        ON DUPLICATE KEY UPDATE
            total_count   = VALUES(total_count),
            pos_ratio     = VALUES(pos_ratio),
            neg_ratio     = VALUES(neg_ratio),
            neu_ratio     = VALUES(neu_ratio),
            avg_sentiment = VALUES(avg_sentiment),
            active_users  = VALUES(active_users)
    """
    return _execute_batch(sql, rows)


# -------------------- 批量插入/更新：关键词统计 --------------------
def upsert_keyword_stats(rows):
    """
    rows: list of dict {window_start, keyword, frequency, sentiment_avg}
    """
    if not rows:
        return 0

    sql = """
        INSERT INTO keyword_stats
            (window_start, keyword, frequency, sentiment_avg)
        VALUES (%(window_start)s, %(keyword)s, %(frequency)s, %(sentiment_avg)s)
        ON DUPLICATE KEY UPDATE
            frequency    = frequency + VALUES(frequency),
            sentiment_avg = (sentiment_avg + VALUES(sentiment_avg)) / 2
    """
    return _execute_batch(sql, rows)


# -------------------- 插入预警记录 --------------------
def insert_alert(alert_time, metric, value, threshold, message):
    sql = """
        INSERT INTO alert_log (alert_time, metric, value, threshold, message)
        VALUES (%s, %s, %s, %s, %s)
    """
    return _execute_one(sql, (alert_time, metric, value, threshold, message))


# -------------------- 查询接口（供 Dashboard） --------------------

def query_sentiment_metrics(limit=50):
    """查询最近的窗口情感指标"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM sentiment_metrics ORDER BY window_start DESC LIMIT %s",
                (limit,),
            )
            return cur.fetchall()
    finally:
        conn.close()


def query_keyword_stats(window_start=None, limit=20):
    """查询关键词统计"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            if window_start:
                cur.execute(
                    "SELECT * FROM keyword_stats WHERE window_start = %s ORDER BY frequency DESC LIMIT %s",
                    (window_start, limit),
                )
            else:
                cur.execute(
                    "SELECT * FROM keyword_stats ORDER BY window_start DESC, frequency DESC LIMIT %s",
                    (limit,),
                )
            return cur.fetchall()
    finally:
        conn.close()


def query_danmaku_detail(limit=100):
    """查询最近的弹幕明细"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM danmaku_detail ORDER BY ts DESC LIMIT %s",
                (limit,),
            )
            return cur.fetchall()
    finally:
        conn.close()


def query_danmaku_by_window(window_start, window_end):
    """查询某个窗口内的弹幕"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM danmaku_detail WHERE ts >= %s AND ts < %s ORDER BY ts",
                (window_start, window_end),
            )
            return cur.fetchall()
    finally:
        conn.close()


def query_alerts(limit=20):
    """查询最近的预警记录"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM alert_log ORDER BY alert_time DESC LIMIT %s",
                (limit,),
            )
            return cur.fetchall()
    finally:
        conn.close()


def query_latest_metrics():
    """查询最新一条窗口指标"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM sentiment_metrics ORDER BY window_start DESC LIMIT 1"
            )
            return cur.fetchone()
    finally:
        conn.close()


# -------------------- 底层工具 --------------------

def _execute_batch(sql, rows):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            count = cur.executemany(sql, rows)
        conn.commit()
        return count
    except Exception as e:
        conn.rollback()
        logger.error(f"批量写入失败: {e}")
        raise
    finally:
        conn.close()


def _execute_one(sql, args):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            count = cur.execute(sql, args)
        conn.commit()
        return count
    except Exception as e:
        conn.rollback()
        logger.error(f"写入失败: {e}")
        raise
    finally:
        conn.close()

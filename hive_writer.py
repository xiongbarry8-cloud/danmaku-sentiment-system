# ============================================================
# 模拟 Hive 写入 — PyArrow + Parquet 分区存储
# 目录结构: hive_warehouse/{db}/{table}/dt=yyyy-MM-dd/
# ============================================================
import os
import logging
import shutil
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import config

logger = logging.getLogger(__name__)


def _ensure_partition_dir(db, table, dt_str=None):
    """确保分区目录存在，返回路径"""
    if dt_str is None:
        dt_str = datetime.now().strftime("%Y-%m-%d")
    partition = f"dt={dt_str}"
    path = os.path.join(config.HIVE_WAREHOUSE_DIR, f"{db}.db", table, partition)
    os.makedirs(path, exist_ok=True)
    return path


# -------------------- ODS: 原始弹幕 --------------------
def write_ods_danmaku(rows):
    """
    rows: list of dict {user, text, time, ts}
    写入 ods_danmaku 表
    """
    if not rows:
        return

    dt_str = datetime.now().strftime("%Y-%m-%d")
    path = _ensure_partition_dir("danmaku_ods", "ods_danmaku", dt_str)

    recs = []
    for r in rows:
        recs.append({
            "user": str(r.get("user", "匿名")),
            "text": str(r.get("text", "")),
            "time": int(r.get("time", 0)),
            "ts": float(r.get("ts", 0)),
        })

    table = pa.Table.from_pylist(recs)

    existing_files = sorted([
        f for f in os.listdir(path)
        if f.endswith(".parquet") and f.startswith("part-")
    ])
    part_num = len(existing_files)
    file_path = os.path.join(path, f"part-{part_num:05d}.parquet")

    pq.write_table(table, file_path, compression="snappy")
    logger.info(f"Hive ODS: 写入 {len(rows)} 条 → {file_path}")


# -------------------- DWD: 清洗后弹幕 --------------------
def write_dwd_danmaku_clean(rows):
    """
    rows: list of dict {user, text, ts, sentiment_score, sentiment_label, keywords}
    写入 dwd_danmaku_clean 表
    """
    if not rows:
        return

    dt_str = datetime.now().strftime("%Y-%m-%d")
    path = _ensure_partition_dir("danmaku_dwd", "dwd_danmaku_clean", dt_str)

    recs = []
    for r in rows:
        keywords_str = ",".join(r.get("keywords", [])) if isinstance(r.get("keywords"), list) else str(r.get("keywords", ""))
        recs.append({
            "user": str(r.get("user", "匿名")),
            "text": str(r.get("text", "")),
            "ts": float(r.get("ts", 0)),
            "sentiment_score": float(r.get("sentiment_score", 0.5)),
            "sentiment_label": str(r.get("sentiment_label", "中性")),
            "keywords": keywords_str,
        })

    table = pa.Table.from_pylist(recs)

    existing_files = sorted([
        f for f in os.listdir(path)
        if f.endswith(".parquet") and f.startswith("part-")
    ])
    part_num = len(existing_files)
    file_path = os.path.join(path, f"part-{part_num:05d}.parquet")

    pq.write_table(table, file_path, compression="snappy")
    logger.info(f"Hive DWD: 写入 {len(rows)} 条 → {file_path}")


# -------------------- DWS: 10分钟聚合 --------------------
def write_dws_sentiment_10min(rows):
    """
    rows: list of dict {
        window_start, window_end, total_count,
        pos_ratio, neg_ratio, neu_ratio, avg_sentiment,
        active_users, top_keywords
    }
    """
    if not rows:
        return

    dt_str = datetime.now().strftime("%Y-%m-%d")
    path = _ensure_partition_dir("danmaku_dws", "dws_sentiment_10min", dt_str)

    recs = []
    for r in rows:
        recs.append({
            "window_start": int(r.get("window_start", 0)),
            "window_end": int(r.get("window_end", 0)),
            "total_count": int(r.get("total_count", 0)),
            "pos_ratio": float(r.get("pos_ratio", 0.0)),
            "neg_ratio": float(r.get("neg_ratio", 0.0)),
            "neu_ratio": float(r.get("neu_ratio", 0.0)),
            "avg_sentiment": float(r.get("avg_sentiment", 0.5)),
            "active_users": int(r.get("active_users", 0)),
            "top_keywords": str(r.get("top_keywords", "[]")),
        })

    table = pa.Table.from_pylist(recs)

    existing_files = sorted([
        f for f in os.listdir(path)
        if f.endswith(".parquet") and f.startswith("part-")
    ])
    part_num = len(existing_files)
    file_path = os.path.join(path, f"part-{part_num:05d}.parquet")

    pq.write_table(table, file_path, compression="snappy")
    logger.info(f"Hive DWS: 写入 {len(rows)} 条 → {file_path}")


# -------------------- ADS: 每日关键词排行 --------------------
def write_ads_keyword_daily(rows):
    """
    rows: list of dict {keyword, frequency, sentiment_avg, rank}
    """
    if not rows:
        return

    dt_str = datetime.now().strftime("%Y-%m-%d")
    path = _ensure_partition_dir("danmaku_ads", "ads_keyword_daily", dt_str)

    recs = []
    for r in rows:
        recs.append({
            "keyword": str(r.get("keyword", "")),
            "frequency": int(r.get("frequency", 0)),
            "sentiment_avg": float(r.get("sentiment_avg", 0.5)),
            "rank": int(r.get("rank", 0)),
        })

    table = pa.Table.from_pylist(recs)

    existing_files = sorted([
        f for f in os.listdir(path)
        if f.endswith(".parquet") and f.startswith("part-")
    ])
    part_num = len(existing_files)
    file_path = os.path.join(path, f"part-{part_num:05d}.parquet")

    pq.write_table(table, file_path, compression="snappy")
    logger.info(f"Hive ADS: 写入 {len(rows)} 条 → {file_path}")

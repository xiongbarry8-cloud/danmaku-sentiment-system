# ============================================================
# Python 流处理器 (实际运行 Demo)
# Kafka Consumer → 清洗 → 分词 → 情感分析 → 窗口聚合 → MySQL + Hive
# 功能完全等价于 flink_job.py，但使用纯 Python 实现
# ============================================================
import json
import re
import time
import logging
import traceback
from collections import Counter, OrderedDict, defaultdict
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError

import config
import mysql_writer
import hive_writer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("stream_processor")

# ============================================================
# NLP 工具函数（复用 dashboard_NLP 的逻辑，本地实现）
# ============================================================

# --- 情感分析 ---
try:
    import torch
    from transformers import pipeline

    _sent_model = pipeline(
        "sentiment-analysis",
        model=config.SENTIMENT_MODEL_NAME,
        tokenizer=config.TOKENIZER_NAME,
        framework="pt",
        device=0 if torch.cuda.is_available() else -1,
    )
    HAS_MODEL = True
    logger.info(f"RoBERTa 情感模型已加载 (device={'cuda' if torch.cuda.is_available() else 'cpu'})")
except Exception:
    _sent_model = None
    HAS_MODEL = False
    logger.warning("RoBERTa 模型不可用，回退到规则引擎")

POSITIVE_WORDS = {"好", "喜欢", "开心", "快乐", "牛", "厉害", "赞", "棒", "可爱", "支持", "优秀", "哈哈", "爱"}
NEGATIVE_WORDS = {"差", "讨厌", "难受", "无聊", "垃圾", "烦", "生气", "失望", "哭", "尴尬", "糟糕"}
POSITIVE_HINTS = {"POSITIVE", "LABEL_1", "POS", "1", "正", "积极"}
NEGATIVE_HINTS = {"NEGATIVE", "LABEL_0", "NEG", "0", "负", "消极"}

SENTIMENT_CACHE = OrderedDict()


def _heuristic_sentiment(text):
    lowered = text.lower()
    pos = sum(1 for w in POSITIVE_WORDS if w in lowered)
    neg = sum(1 for w in NEGATIVE_WORDS if w in lowered)
    return (pos + 1) / (pos + neg + 2)


def _model_sentiment(text):
    if _sent_model is None:
        return _heuristic_sentiment(text)

    if text in SENTIMENT_CACHE:
        SENTIMENT_CACHE.move_to_end(text)
        return SENTIMENT_CACHE[text]

    try:
        result = _sent_model(text, truncation=True, max_length=128)[0]
        label = str(result.get("label", "")).strip().upper()
        score = float(result.get("score", 0.5))

        if label in POSITIVE_HINTS:
            final = score
        elif label in NEGATIVE_HINTS:
            final = 1.0 - score
        else:
            final = score

        final = max(0.0, min(1.0, final))

        SENTIMENT_CACHE[text] = final
        SENTIMENT_CACHE.move_to_end(text)
        while len(SENTIMENT_CACHE) > config.SENTIMENT_CACHE_SIZE:
            SENTIMENT_CACHE.popitem(last=False)
        return final
    except Exception:
        return _heuristic_sentiment(text)


def _score_to_label(score):
    if score >= 0.6:
        return "积极"
    if score <= 0.4:
        return "消极"
    return "中性"


# --- 分词 ---
try:
    import jieba
    HAS_JIEBA = True
except Exception:
    HAS_JIEBA = False

STOPWORDS = {
    "就是", "这个", "那个", "然后", "你们", "我们", "他们",
    "真的", "现在", "感觉", "哈哈哈", "哈哈哈哈", "主播", "直播",
    "一下", "不是", "没有", "可以", "还是", "什么", "怎么",
    "今天", "一个", "一下子",
}


def tokenize_clean(text):
    if HAS_JIEBA:
        try:
            tokens = jieba.lcut(text, cut_all=False)
        except Exception:
            tokens = re.findall(r"[\u4e00-\u9fff]{2,}|[a-zA-Z0-9_]{2,}", text.lower())
    else:
        tokens = re.findall(r"[\u4e00-\u9fff]{2,}|[a-zA-Z0-9_]{2,}", text.lower())

    cleaned = []
    for token in tokens:
        token = token.strip().lower()
        if len(token) < 2:
            continue
        if token.isdigit():
            continue
        if token in STOPWORDS:
            continue
        cleaned.append(token)
    return cleaned


# --- 文本清洗 ---
def clean_text(text):
    """去除特殊字符，保留中文/英文/数字/空格"""
    if not text:
        return ""
    text = re.sub(r"<[^>]*>", "", text)        # HTML 标签
    text = re.sub(r"[^\u4e00-\u9fa5a-zA-Z0-9\s]", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


# ============================================================
# 去重器
# ============================================================
class Deduplicator:
    """LRU 去重：缓存最近的 N 条文本"""
    def __init__(self, max_size=5000):
        self.cache = OrderedDict()
        self.max_size = max_size

    def is_duplicate(self, text):
        if text in self.cache:
            self.cache.move_to_end(text)
            return True
        self.cache[text] = True
        self.cache.move_to_end(text)
        if len(self.cache) > self.max_size:
            self.cache.popitem(last=False)
        return False


# ============================================================
# 窗口聚合器
# ============================================================
class WindowAggregator:
    def __init__(self, window_sec=30):
        self.window_sec = window_sec
        self.buffer = []          # list of dict {ts, user, score, label, keywords}
        self.current_start = None

    def add_event(self, ts, user, score, label, keywords):
        self.buffer.append({
            "ts": ts,
            "user": user,
            "score": score,
            "label": label,
            "keywords": keywords,
        })

    def should_flush(self):
        """如果窗口内数据跨过 30s 边界，触发 flush"""
        if not self.buffer:
            return False
        min_ts = min(e["ts"] for e in self.buffer)
        max_ts = max(e["ts"] for e in self.buffer)
        if self.current_start is None:
            self.current_start = int(min_ts // self.window_sec) * self.window_sec
            return False
        return max_ts >= self.current_start + self.window_sec

    def flush(self):
        if not self.buffer:
            return None

        window_start = self.current_start
        window_end = window_start + self.window_sec

        events = self.buffer
        total = len(events)
        pos_count = sum(1 for e in events if e["label"] == "积极")
        neg_count = sum(1 for e in events if e["label"] == "消极")
        neu_count = total - pos_count - neg_count

        scores = [e["score"] for e in events]
        avg_sentiment = sum(scores) / total if total else 0.5
        users = set(e["user"] for e in events)

        # 关键词统计
        kw_counter = Counter()
        kw_scores = defaultdict(list)
        for e in events:
            for kw in e["keywords"]:
                kw_counter[kw] += 1
                kw_scores[kw].append(e["score"])

        top_keywords = kw_counter.most_common(config.TOP_K_KEYWORDS)
        keyword_rows = [
            {
                "window_start": float(window_start),
                "keyword": kw,
                "frequency": freq,
                "sentiment_avg": round(sum(kw_scores[kw]) / len(kw_scores[kw]), 4),
            }
            for kw, freq in top_keywords
        ]

        metrics = {
            "window_start": float(window_start),
            "window_end": float(window_end),
            "total_count": total,
            "pos_ratio": round(pos_count / total, 4) if total else 0,
            "neg_ratio": round(neg_count / total, 4) if total else 0,
            "neu_ratio": round(neu_count / total, 4) if total else 0,
            "avg_sentiment": round(avg_sentiment, 4),
            "active_users": len(users),
        }

        # 负面预警
        if metrics["neg_ratio"] > config.NEGATIVE_THRESHOLD:
            alert_msg = (
                f"[WARNING] 负面情绪占比 {metrics['neg_ratio']*100:.1f}% "
                f"超过阈值 {config.NEGATIVE_THRESHOLD*100:.0f}%！"
                f"窗口: {window_start} ~ {window_end}, 弹幕数: {total}"
            )
            logger.warning(alert_msg)

            try:
                mysql_writer.insert_alert(
                    alert_time=time.time(),
                    metric="neg_ratio",
                    value=metrics["neg_ratio"],
                    threshold=config.NEGATIVE_THRESHOLD,
                    message=alert_msg,
                )
            except Exception as e:
                logger.error(f"写入告警失败: {e}")

        # 重置 buffer
        self.buffer = []
        self.current_start = int(window_end // self.window_sec) * self.window_sec

        return metrics, keyword_rows

    def force_flush(self):
        """强制 flush 当前 buffer（关闭时使用）"""
        if not self.buffer:
            return None
        if self.current_start is None:
            self.current_start = int(min(e["ts"] for e in self.buffer) // self.window_sec) * self.window_sec
        result = self.flush()
        return result


# ============================================================
# 处理单条弹幕
# ============================================================
def process_danmaku(item, dedup):
    """
    处理一条弹幕 item {user, text, time}
    返回 dict 或 None（重复/无效）
    """
    text = str(item.get("text", "")).strip()
    if not text or len(text) <= 1:
        return None

    # 清洗
    text = clean_text(text)
    if not text:
        return None

    # 去重
    if dedup.is_duplicate(text):
        return None

    # 情感分析
    score = _model_sentiment(text)
    label = _score_to_label(score)

    # 分词
    keywords = tokenize_clean(text)

    # 时间戳
    raw_time = item.get("time", time.time() * 1000)
    ts = normalize_ts(raw_time)

    return {
        "ts": ts,
        "user": str(item.get("user", "")).strip() or "匿名",
        "text": text,
        "sentiment_score": round(score, 4),
        "sentiment_label": label,
        "keywords": keywords,
    }


def normalize_ts(value):
    if isinstance(value, (int, float)):
        if value > 1e12:
            return float(value) / 1000.0
        if value > 1e9:
            return float(value)
    return time.time()


# ============================================================
# Kafka Consumer 主循环
# ============================================================
def create_consumer():
    return KafkaConsumer(
        config.KAFKA_TOPIC_RAW,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.KAFKA_CONSUMER_GROUP,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        max_poll_records=config.BATCH_SIZE,
        fetch_max_wait_ms=config.POLL_TIMEOUT_MS,
    )


def main():
    logger.info("========== Stream Processor 启动 ==========")
    logger.info(f"Kafka: {config.KAFKA_BOOTSTRAP_SERVERS} / topic={config.KAFKA_TOPIC_RAW}")
    logger.info(f"MySQL: {config.MYSQL_HOST}:{config.MYSQL_PORT}/{config.MYSQL_DATABASE}")
    logger.info(f"Hive Warehouse: {config.HIVE_WAREHOUSE_DIR}")

    dedup = Deduplicator(max_size=5000)
    aggregator = WindowAggregator(window_sec=config.WINDOW_SECONDS)

    while True:
        try:
            consumer = create_consumer()
            logger.info("Kafka Consumer 已连接，等待弹幕...")

            for msg in consumer:
                try:
                    item = msg.value
                    result = process_danmaku(item, dedup)
                    if result is None:
                        continue

                    # 写入弹幕明细到 MySQL + Hive
                    detail_row = {
                        "ts": result["ts"],
                        "user": result["user"],
                        "text": result["text"],
                        "sentiment_score": result["sentiment_score"],
                        "sentiment_label": result["sentiment_label"],
                        "keywords": ",".join(result["keywords"]),
                    }
                    try:
                        mysql_writer.insert_danmaku_batch([detail_row])
                    except Exception:
                        logger.warning(f"MySQL 明细写入失败，跳过: {result['text'][:30]}")

                    # 写入 Hive ODS + DWD
                    try:
                        hive_writer.write_ods_danmaku([{
                            "user": result["user"],
                            "text": result["text"],
                            "time": item.get("time", int(result["ts"] * 1000)),
                            "ts": result["ts"],
                        }])
                        hive_writer.write_dwd_danmaku_clean([{
                            "user": result["user"],
                            "text": result["text"],
                            "ts": result["ts"],
                            "sentiment_score": result["sentiment_score"],
                            "sentiment_label": result["sentiment_label"],
                            "keywords": result["keywords"],
                        }])
                    except Exception:
                        logger.warning("Hive 写入失败，跳过")

                    # 窗口聚合
                    aggregator.add_event(
                        ts=result["ts"],
                        user=result["user"],
                        score=result["sentiment_score"],
                        label=result["sentiment_label"],
                        keywords=result["keywords"],
                    )

                    if aggregator.should_flush():
                        flush_result = aggregator.flush()
                        if flush_result:
                            metrics, keyword_rows = flush_result
                            logger.info(
                                f"窗口 [{metrics['window_start']:.0f} ~ {metrics['window_end']:.0f}] "
                                f"弹幕: {metrics['total_count']}, "
                                f"正面: {metrics['pos_ratio']:.1%}, "
                                f"负面: {metrics['neg_ratio']:.1%}, "
                                f"平均情感: {metrics['avg_sentiment']:.3f}"
                            )

                            try:
                                mysql_writer.upsert_sentiment_metrics([metrics])
                                if keyword_rows:
                                    mysql_writer.upsert_keyword_stats(keyword_rows)
                            except Exception as e:
                                logger.error(f"窗口写入失败: {e}")

                except KeyboardInterrupt:
                    raise
                except Exception as e:
                    logger.error(f"消息处理异常: {e}\n{traceback.format_exc()}")

        except KeyboardInterrupt:
            logger.info("收到停止信号，处理最后窗口...")
            flush_result = aggregator.force_flush()
            if flush_result:
                metrics, keyword_rows = flush_result
                try:
                    mysql_writer.upsert_sentiment_metrics([metrics])
                    if keyword_rows:
                        mysql_writer.upsert_keyword_stats(keyword_rows)
                except Exception:
                    pass
            break
        except Exception as e:
            logger.error(f"Consumer 异常，5秒后重连: {e}")
            time.sleep(5)

    consumer.close()
    logger.info("Stream Processor 已停止")


if __name__ == "__main__":
    main()

import json
import os
import re
import time
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass

import pandas as pd
import numpy as np
import streamlit as st

try:
    import config
except ImportError:
    config = None

try:
    import mysql_writer
    HAS_MYSQL = True
except Exception:
    HAS_MYSQL = False
try:
    import torch
    from transformers import pipeline

    HAS_TRANSFORMERS = True
except Exception:
    torch = None
    pipeline = None
    HAS_TRANSFORMERS = False

try:
    import jieba

    HAS_JIEBA = True
    JIEBA_FILE = getattr(jieba, "__file__", "unknown")
except Exception:
    HAS_JIEBA = False
    JIEBA_FILE = ""

try:
    from wordcloud import WordCloud

    HAS_WORDCLOUD = True
except Exception:
    HAS_WORDCLOUD = False


POSITIVE_WORDS = {
    "好",
    "喜欢",
    "开心",
    "快乐",
    "牛",
    "厉害",
    "赞",
    "棒",
    "可爱",
    "支持",
    "优秀",
    "哈哈",
    "爱",
}
NEGATIVE_WORDS = {
    "差",
    "讨厌",
    "难受",
    "无聊",
    "垃圾",
    "烦",
    "生气",
    "失望",
    "哭",
    "尴尬",
    "糟糕",
}
STOPWORDS = {
    "就是",
    "这个",
    "那个",
    "然后",
    "你们",
    "我们",
    "他们",
    "真的",
    "现在",
    "感觉",
    "哈哈哈",
    "哈哈哈哈",
    "主播",
    "直播",
    "一下",
    "不是",
    "没有",
    "可以",
    "还是",
    "什么",
    "怎么",
    "今天",
    "一个",
    "一下子",
}

SENTIMENT_CACHE_MAX = 20000
SENTIMENT_CACHE = OrderedDict()
POSITIVE_HINTS = {"POSITIVE", "LABEL_1", "POS", "1", "正", "积极"}
NEGATIVE_HINTS = {"NEGATIVE", "LABEL_0", "NEG", "0", "负", "消极"}


@st.cache_resource(show_spinner=False)
def _load_sentiment_model():
    if not HAS_TRANSFORMERS:
        return None
    device = 0 if (torch is not None and torch.cuda.is_available()) else -1
    return pipeline(
        "sentiment-analysis",
        model="uer/roberta-base-finetuned-jd-binary-chinese",
        tokenizer="uer/roberta-base-finetuned-jd-binary-chinese",
        framework="pt",
        device=device,
    )


try:
    sentiment_model = _load_sentiment_model()
except Exception:
    sentiment_model = None


def _normalize_label_text(label):
    return str(label).strip().upper()


def _label_indicates_positive(label):
    text = _normalize_label_text(label)
    if text in POSITIVE_HINTS:
        return True
    if text in NEGATIVE_HINTS:
        return False
    if "POS" in text or "正" in text:
        return True
    if "NEG" in text or "负" in text:
        return False
    return None


@dataclass
class DanmuEvent:
    ts: float
    user: str
    text: str
    sentiment_score: float
    sentiment_label: str


def normalize_ts(value):
    now = time.time()
    if isinstance(value, (int, float)):
        if value > 1e12:
            return float(value) / 1000.0
        if value > 1e9:
            return float(value)
    return now


def guess_font_path():
    candidates = [
        "C:/Windows/Fonts/msyh.ttc",
        "C:/Windows/Fonts/simhei.ttf",
        "/System/Library/Fonts/PingFang.ttc",
        "/System/Library/Fonts/Hiragino Sans GB.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    ]
    for font_path in candidates:
        if os.path.exists(font_path):
            return font_path
    return ""


def heuristic_sentiment(text):
    lowered = text.lower()
    pos = sum(1 for w in POSITIVE_WORDS if w in lowered)
    neg = sum(1 for w in NEGATIVE_WORDS if w in lowered)
    return (pos + 1) / (pos + neg + 2)


def _positive_score_from_model_output(label, raw_score):
    score = float(raw_score)
    label_positive = _label_indicates_positive(label)
    if label_positive is True:
        pos_score = score
    elif label_positive is False:
        pos_score = 1.0 - score
    else:
        pos_score = score

    return max(0.0, min(1.0, pos_score))

def _map_score_to_label(score):
    if score >= 0.6:
        return "积极"
    if score <= 0.4:
        return "消极"
    return "中性"


def _get_cached_sentiment(text):
    if text in SENTIMENT_CACHE:
        SENTIMENT_CACHE.move_to_end(text)
        return SENTIMENT_CACHE[text]
    return None


def _set_cached_sentiment(text, score):
    SENTIMENT_CACHE[text] = score
    SENTIMENT_CACHE.move_to_end(text)
    while len(SENTIMENT_CACHE) > SENTIMENT_CACHE_MAX:
        SENTIMENT_CACHE.popitem(last=False)


def analyze_sentiment_batch(texts):
    if not texts:
        return []

    cleaned = []
    for text in texts:
        text = (text or "").strip()
        cleaned.append(text[:256] if text else "")

    if sentiment_model is not None:
        try:
            uncached_texts = []
            for text in dict.fromkeys(cleaned):
                if not text:
                    continue
                if _get_cached_sentiment(text) is None:
                    uncached_texts.append(text)

            if uncached_texts:
                for i in range(0, len(uncached_texts), 256):
                    chunk = uncached_texts[i : i + 256]
                    outputs = sentiment_model(
                        chunk,
                        truncation=True,
                        max_length=128,
                        batch_size=32,
                    )
                    if isinstance(outputs, dict):
                        outputs = [outputs]
                    for text, out in zip(chunk, outputs):
                        score = _positive_score_from_model_output(
                            out.get("label"), out.get("score", 0.5)
                        )
                        _set_cached_sentiment(text, score)

            results = []
            for text in cleaned:
                if not text:
                    score = 0.5
                else:
                    cached_score = _get_cached_sentiment(text)
                    score = cached_score if cached_score is not None else heuristic_sentiment(text)
                results.append((score, _map_score_to_label(score)))
            return results
        except Exception:
            pass

    results = []
    for text in cleaned:
        score = heuristic_sentiment(text) if text else 0.5
        results.append((score, _map_score_to_label(score)))
    return results


def analyze_sentiment(text):
    return analyze_sentiment_batch([text])[0]


def tokenize_text(text):
    tokens = []
    if HAS_JIEBA:
        try:
            if hasattr(jieba, "lcut"):
                tokens = jieba.lcut(text, cut_all=False)
            elif hasattr(jieba, "cut"):
                tokens = list(jieba.cut(text, cut_all=False))
        except Exception:
            tokens = []

    if not tokens:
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


def init_state():
    if "reader_file" not in st.session_state:
        st.session_state.reader_file = ""
    if "reader_offset" not in st.session_state:
        st.session_state.reader_offset = 0
    if "reader_partial" not in st.session_state:
        st.session_state.reader_partial = ""
    if "events" not in st.session_state:
        st.session_state.events = deque(maxlen=30000)
    if "latest" not in st.session_state:
        st.session_state.latest = deque(maxlen=40)
    if "last_new_count" not in st.session_state:
        st.session_state.last_new_count = 0
    if "font_path_default" not in st.session_state:
        st.session_state.font_path_default = guess_font_path()


def reset_reader(file_path):
    st.session_state.reader_file = file_path
    st.session_state.reader_offset = 0
    st.session_state.reader_partial = ""
    st.session_state.events = deque(maxlen=30000)
    st.session_state.latest = deque(maxlen=40)
    st.session_state.last_new_count = 0


def read_incremental_jsonl(file_path):
    if st.session_state.reader_file != file_path:
        reset_reader(file_path)

    if not os.path.exists(file_path):
        return []

    current_size = os.path.getsize(file_path)
    if current_size < st.session_state.reader_offset:
        st.session_state.reader_offset = 0
        st.session_state.reader_partial = ""

    with open(file_path, "r", encoding="utf-8") as f:
        f.seek(st.session_state.reader_offset)
        chunk = f.read()
        st.session_state.reader_offset = f.tell()

    if not chunk:
        return []

    merged = st.session_state.reader_partial + chunk
    decoder = json.JSONDecoder()
    idx = 0
    total = len(merged)

    parsed_items = []
    while idx < total:
        while idx < total and merged[idx].isspace():
            idx += 1

        if merged.startswith("\\r\\n", idx):
            idx += 4
            continue
        if merged.startswith("\\n", idx):
            idx += 2
            continue
        if idx >= total:
            break

        try:
            obj, end = decoder.raw_decode(merged, idx)
            idx = end
        except json.JSONDecodeError:
            next_obj = merged.find("{", idx + 1)
            if next_obj == -1:
                break
            idx = next_obj
            continue

        text = str(obj.get("text", "")).strip()
        if not text:
            continue

        parsed_items.append(
            {
                "ts": normalize_ts(obj.get("time")),
                "user": (str(obj.get("user", "")).strip() or "匿名"),
                "text": text,
            }
        )

    st.session_state.reader_partial = merged[idx:]

    scores_and_labels = analyze_sentiment_batch([item["text"] for item in parsed_items])
    new_events = []
    for item, (score, label) in zip(parsed_items, scores_and_labels):
        new_events.append(
            DanmuEvent(
                ts=item["ts"],
                user=item["user"],
                text=item["text"],
                sentiment_score=score,
                sentiment_label=label,
            )
        )
    return new_events


def short_text(text, max_len):
    compact = " ".join(text.split())
    if len(compact) <= max_len:
        return compact
    return compact[: max_len - 3] + "..."


def update_cache(new_events, window_sec):
    now = time.time()
    for event in new_events:
        st.session_state.events.append(event)
        st.session_state.latest.append(event)

    cutoff = now - window_sec
    while st.session_state.events and st.session_state.events[0].ts < cutoff:
        st.session_state.events.popleft()

    st.session_state.last_new_count = len(new_events)


def build_rate_df(events, window_sec):
    now_sec = int(time.time())
    start_sec = now_sec - window_sec + 1
    counts = [0] * window_sec

    for event in events:
        idx = int(event.ts) - start_sec
        if 0 <= idx < window_sec:
            counts[idx] += 1

    timeline = [pd.Timestamp.fromtimestamp(start_sec + i) for i in range(window_sec)]
    return pd.DataFrame({"time": timeline, "count": counts}).set_index("time")


def build_top_users_df(events, top_n):
    counter = Counter(event.user for event in events)
    rows = counter.most_common(top_n)
    if not rows:
        return pd.DataFrame(columns=["用户", "发言次数"])
    return pd.DataFrame(rows, columns=["用户", "发言次数"])


def build_top_texts_df(events, top_n):
    counter = Counter(short_text(event.text, 22) for event in events)
    rows = counter.most_common(top_n)
    if not rows:
        return pd.DataFrame(columns=["弹幕", "次数"])
    return pd.DataFrame(rows, columns=["弹幕", "次数"])


def build_sentiment_dist_df(events):
    counts = Counter(event.sentiment_label for event in events)
    rows = [("积极", counts.get("积极", 0)), ("中性", counts.get("中性", 0)), ("消极", counts.get("消极", 0))]
    return pd.DataFrame(rows, columns=["情绪", "数量"])


def build_sentiment_trend_df(events, window_sec):
    if not events:
        return pd.DataFrame(columns=["情感均值"])

    bucket_sec = max(5, window_sec // 20)
    df = pd.DataFrame(
        {
            "time": [pd.Timestamp.fromtimestamp(event.ts) for event in events],
            "score": [event.sentiment_score for event in events],
        }
    )
    trend_df = (
        df.set_index("time")
        .resample(f"{bucket_sec}s")
        .mean(numeric_only=True)
        .rename(columns={"score": "情感均值"})
    )
    return trend_df


def build_word_freq(events, max_terms=400):
    counter = Counter()
    for event in events:
        counter.update(tokenize_text(event.text))
    if max_terms <= 0:
        return {}
    return dict(counter.most_common(max_terms))


def build_wordcloud_image(word_freq, font_path, max_words):
    if not HAS_WORDCLOUD:
        return None, "缺少 `wordcloud` 包，先安装：pip install wordcloud"
    if not word_freq:
        return None, "词云数据为空，等待更多弹幕..."

    try:
        cloud = WordCloud(
            width=1200,
            height=520,
            background_color="white",
            font_path=font_path or None,
            max_words=max_words,
            collocations=False,
        )
        cloud.generate_from_frequencies(word_freq)
        return cloud.to_array(), ""
    except Exception as exc:
        return None, f"词云生成失败: {exc}"


def build_heatmap_df(events):
    """构建互动峰值时段热力图数据: 行=10分钟桶, 列=小时"""
    if len(events) < 10:
        return pd.DataFrame()

    records = []
    for event in events:
        dt = pd.Timestamp.fromtimestamp(event.ts)
        records.append({
            "hour": dt.hour,
            "minute_bucket": (dt.minute // 10) * 10,  # 0, 10, 20, 30, 40, 50
        })

    df = pd.DataFrame(records)
    heatmap = df.groupby(["minute_bucket", "hour"]).size().unstack(fill_value=0)

    all_hours = list(range(24))
    all_buckets = [0, 10, 20, 30, 40, 50]
    heatmap = heatmap.reindex(index=all_buckets, columns=all_hours, fill_value=0)
    heatmap.index = [f"{b:02d}" for b in all_buckets]
    heatmap.columns = [f"{h:02d}" for h in all_hours]

    return heatmap


def build_latest_df():
    rows = []
    for event in reversed(st.session_state.latest):
        rows.append(
            {
                "时间": time.strftime("%H:%M:%S", time.localtime(event.ts)),
                "用户": short_text(event.user, 16),
                "内容": short_text(event.text, 80),
                "情绪": event.sentiment_label,
                "情感分数": round(event.sentiment_score, 3),
            }
        )
    return pd.DataFrame(rows)


st.set_page_config(page_title="抖音直播弹幕 Dashboard", layout="wide")
init_state()
st.title("抖音直播弹幕实时 Dashboard")

# ==================== MySQL 数据读取 ====================
def read_from_mysql(window_sec):
    """从 MySQL 读取最近窗口内的弹幕数据和指标"""
    try:
        detail_rows = mysql_writer.query_danmaku_detail(limit=2000)
        metric_rows = mysql_writer.query_sentiment_metrics(limit=1)
        keyword_rows = mysql_writer.query_keyword_stats(limit=50)
        alert_rows = mysql_writer.query_alerts(limit=10)

        now = time.time()
        cutoff = now - window_sec

        events_list = []
        for row in detail_rows:
            ts = float(row.get("ts", 0))
            if ts < cutoff:
                continue
            events_list.append(DanmuEvent(
                ts=ts,
                user=str(row.get("user", "匿名")),
                text=str(row.get("text", "")),
                sentiment_score=float(row.get("sentiment_score", 0.5)),
                sentiment_label=str(row.get("sentiment_label", "中性")),
            ))

        latest_metric = metric_rows[0] if metric_rows else None
        return events_list, latest_metric, keyword_rows, alert_rows
    except Exception as e:
        st.error(f"MySQL 读取失败: {e}")
        return [], None, [], []


def load_mysql_events_into_session(events_list):
    """将 MySQL 读取的事件加载到 session_state"""
    now = time.time()
    for event in events_list:
        if event not in st.session_state.events:
            st.session_state.events.append(event)

    for event in reversed(list(st.session_state.latest)):
        pass

    for event in events_list:
        if event not in st.session_state.latest:
            st.session_state.latest.append(event)

    st.session_state.last_new_count = len(events_list)


with st.sidebar:
    st.header("数据源")
    if HAS_MYSQL:
        data_source = st.radio(
            "选择数据源",
            options=["MySQL", "JSONL"],
            index=0,
            help="MySQL: 实时流处理数据 | JSONL: 本地文件回退",
        )
    else:
        data_source = "JSONL"
        st.warning("MySQL 不可用，仅 JSONL 模式")
        st.caption("安装 pymysql: pip install pymysql DBUtils")

    st.header("参数配置")
    if data_source == "JSONL":
        file_path = st.text_input("JSONL 文件路径", value="test.jsonl")
    window_sec = st.slider("统计窗口（秒）", min_value=30, max_value=600, value=120, step=10)
    top_n = st.slider("Top 条目数", min_value=5, max_value=20, value=10, step=1)
    refresh_ms = st.slider("刷新间隔（毫秒）", min_value=500, max_value=5000, value=2000, step=100)

    st.header("分析配置")
    wordcloud_words = st.slider("词云最大词数", min_value=50, max_value=300, value=120, step=10)
    font_path = st.text_input("词云字体路径", value=st.session_state.font_path_default)

    sentiment_engine = "Transformer(RoBERTa)" if sentiment_model is not None else "规则词典"
    st.caption(f"情感引擎: {sentiment_engine}")
    st.caption(f"分词引擎: {'jieba' if HAS_JIEBA else '简化分词'}")
    if HAS_JIEBA:
        st.caption(f"jieba 模块路径: {JIEBA_FILE}")
    st.caption(f"词云支持: {'已启用' if HAS_WORDCLOUD else '未安装 wordcloud'}")

# ==================== 数据加载 ====================
if data_source == "MySQL" and HAS_MYSQL:
    events_list, latest_metric, keyword_rows, alert_rows = read_from_mysql(window_sec)
    load_mysql_events_into_session(events_list)
    events = list(st.session_state.events)
else:
    if not os.path.exists(file_path):
        st.error(f"文件不存在: {file_path}")
        st.stop()
    new_events = read_incremental_jsonl(file_path)
    update_cache(new_events, window_sec)
    events = list(st.session_state.events)

# ==================== 指标计算 ====================
total_count = len(events)
unique_users = len({event.user for event in events})
rate_per_min = round(total_count / max(window_sec, 1) * 60, 1)
avg_sentiment = round(
    sum(event.sentiment_score for event in events) / len(events), 3
) if events else 0.5

# 负面预警状态
if data_source == "MySQL" and latest_metric:
    neg_ratio_val = float(latest_metric.get("neg_ratio", 0))
    alert_threshold = config.NEGATIVE_THRESHOLD if config else 0.4
    alert_active = neg_ratio_val > alert_threshold
else:
    neg_count = sum(1 for e in events if e.sentiment_label == "消极")
    neg_ratio_val = neg_count / total_count if total_count > 0 else 0.0
    alert_threshold = 0.4
    alert_active = neg_ratio_val > alert_threshold

metric_cols = st.columns(6)
metric_cols[0].metric("窗口弹幕总数", total_count)
metric_cols[1].metric("窗口活跃用户", unique_users)
metric_cols[2].metric("估算每分钟弹幕", rate_per_min)
metric_cols[3].metric("本轮新增", st.session_state.last_new_count)
metric_cols[4].metric("平均情感分", avg_sentiment)
metric_cols[5].metric(
    "负面预警",
    "是" if alert_active else "否",
    delta=f"{neg_ratio_val * 100:.1f}%",
    delta_color="inverse" if alert_active else "off",
)

if alert_active:
    st.warning(f"负面情绪预警: 负评占比 {neg_ratio_val * 100:.1f}% 超过阈值 {alert_threshold * 100:.0f}%")

# ==================== MySQL 预警记录 ====================
if data_source == "MySQL" and HAS_MYSQL and alert_rows:
    with st.expander("预警记录 (alert_log)", expanded=False):
        alert_df = pd.DataFrame(alert_rows)
        if not alert_df.empty:
            alert_df_display = alert_df.rename(columns={
                "alert_time": "时间", "metric": "指标", "value": "值",
                "threshold": "阈值", "message": "消息",
            })
            st.dataframe(alert_df_display, use_container_width=True, height=200)

if data_source == "JSONL" and not os.path.exists(file_path):
    st.stop()

if not events:
    st.warning("当前窗口没有弹幕数据，请先运行爬虫/流处理器或调大窗口秒数。")
else:
    rate_df = build_rate_df(events, window_sec)
    user_df = build_top_users_df(events, top_n)
    text_df = build_top_texts_df(events, top_n)
    sentiment_dist_df = build_sentiment_dist_df(events)
    sentiment_trend_df = build_sentiment_trend_df(events, window_sec)
    latest_df = build_latest_df()
    word_freq = build_word_freq(events, max_terms=500)
    wordcloud_img, wordcloud_msg = build_wordcloud_image(word_freq, font_path, wordcloud_words)

    row1 = st.columns(2)
    with row1[0]:
        st.subheader("弹幕频率（每秒）")
        st.line_chart(rate_df, height=260)
    with row1[1]:
        st.subheader("活跃用户 Top")
        st.bar_chart(user_df.set_index("用户"), height=260)

    row2 = st.columns(2)
    with row2[0]:
        st.subheader("情感趋势（均值）")
        st.line_chart(sentiment_trend_df, height=260)
    with row2[1]:
        st.subheader("情感分布")
        st.bar_chart(sentiment_dist_df.set_index("情绪"), height=260)

    # 互动峰值时段热力图
    st.subheader("互动峰值时段热力图")
    try:
        heatmap_df = build_heatmap_df(events)
        if heatmap_df is not None and not heatmap_df.empty:
            import altair as alt
            heatmap_long = heatmap_df.reset_index().melt(
                id_vars="index", var_name="hour", value_name="count"
            )
            heatmap_long.columns = ["minute_bucket", "hour", "count"]

            heatmap = alt.Chart(heatmap_long).mark_rect().encode(
                x=alt.X("hour:O", title="小时"),
                y=alt.Y("minute_bucket:O", title="分钟段", sort="descending"),
                color=alt.Color("count:Q", scale=alt.Scale(scheme="redyellowgreen"), title="弹幕数"),
                tooltip=["hour", "minute_bucket", "count"],
            ).properties(
                width=700, height=300,
                title="互动峰值时段分布"
            )
            st.altair_chart(heatmap, use_container_width=True)
        else:
            st.info("数据不足，无法生成热力图")
    except Exception as e:
        st.info(f"热力图生成失败 (可能需要更多数据): {e}")

    row3 = st.columns(2)
    with row3[0]:
        st.subheader("词云图")
        if wordcloud_img is not None:
            st.image(wordcloud_img, use_container_width=True)
        else:
            st.info(wordcloud_msg)
    with row3[1]:
        st.subheader("高频弹幕 Top")
        st.bar_chart(text_df.set_index("弹幕"), height=320)

    st.subheader("最新弹幕")
    st.dataframe(latest_df, use_container_width=True, height=280)

if data_source == "JSONL":
    st.caption(
        f"已监听: {file_path} | 当前时间: {time.strftime('%H:%M:%S')} | 下次刷新: {refresh_ms} ms"
    )
    if os.path.exists(file_path):
        st.caption(
            f"文件大小: {os.path.getsize(file_path)} bytes | 读取偏移: {st.session_state.reader_offset}"
        )
    else:
        st.caption("文件状态: 不存在，请检查绝对路径。")
else:
    st.caption(
        f"数据源: MySQL | {config.MYSQL_HOST}:{config.MYSQL_PORT}/{config.MYSQL_DATABASE if config else 'danmaku_db'} "
        f"| 当前时间: {time.strftime('%H:%M:%S')} | 下次刷新: {refresh_ms} ms"
    )
time.sleep(refresh_ms / 1000.0)
st.rerun()

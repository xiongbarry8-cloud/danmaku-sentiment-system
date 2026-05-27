import json
import os
import time
from collections import Counter, deque
from dataclasses import dataclass

import pandas as pd
import streamlit as st


@dataclass
class DanmuEvent:
    ts: float
    user: str
    text: str


def normalize_ts(value):
    now = time.time()
    if isinstance(value, (int, float)):
        if value > 1e12:
            return float(value) / 1000.0
        if value > 1e9:
            return float(value)
    return now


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
    lines = merged.split("\n")
    st.session_state.reader_partial = lines.pop() if lines else ""

    new_events = []
    for raw in lines:
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            continue

        text = str(obj.get("text", "")).strip()
        if not text:
            continue

        new_events.append(
            DanmuEvent(
                ts=normalize_ts(obj.get("time")),
                user=(str(obj.get("user", "")).strip() or "匿名"),
                text=text,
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

    for e in events:
        idx = int(e.ts) - start_sec
        if 0 <= idx < window_sec:
            counts[idx] += 1

    timeline = [pd.Timestamp.fromtimestamp(start_sec + i) for i in range(window_sec)]
    return pd.DataFrame({"time": timeline, "count": counts}).set_index("time")


def build_top_users_df(events, top_n):
    counter = Counter(e.user for e in events)
    rows = counter.most_common(top_n)
    if not rows:
        return pd.DataFrame(columns=["用户", "发言次数"])
    return pd.DataFrame(rows, columns=["用户", "发言次数"])


def build_top_texts_df(events, top_n):
    counter = Counter(short_text(e.text, 22) for e in events)
    rows = counter.most_common(top_n)
    if not rows:
        return pd.DataFrame(columns=["弹幕", "次数"])
    return pd.DataFrame(rows, columns=["弹幕", "次数"])


def build_latest_df():
    rows = []
    for e in reversed(st.session_state.latest):
        rows.append(
            {
                "时间": time.strftime("%H:%M:%S", time.localtime(e.ts)),
                "用户": short_text(e.user, 16),
                "内容": short_text(e.text, 80),
            }
        )
    return pd.DataFrame(rows)


st.set_page_config(page_title="抖音直播弹幕 Dashboard", layout="wide")
init_state()

st.title("抖音直播弹幕实时 Dashboard")

with st.sidebar:
    st.header("参数配置")
    file_path = st.text_input("JSONL 文件路径", value="test.jsonl")
    window_sec = st.slider("统计窗口（秒）", min_value=30, max_value=300, value=60, step=10)
    top_n = st.slider("Top 条目数", min_value=5, max_value=20, value=10, step=1)
    refresh_ms = st.slider("刷新间隔（毫秒）", min_value=500, max_value=5000, value=1000, step=100)
    st.caption("保持爬虫持续写入同一个 JSONL 文件。")

new_events = read_incremental_jsonl(file_path)
update_cache(new_events, window_sec)

events = list(st.session_state.events)
total_count = len(events)
unique_users = len({e.user for e in events})
rate_per_min = round(total_count / max(window_sec, 1) * 60, 1)

metric_cols = st.columns(4)
metric_cols[0].metric("窗口弹幕总数", total_count)
metric_cols[1].metric("窗口活跃用户", unique_users)
metric_cols[2].metric("估算每分钟弹幕", rate_per_min)
metric_cols[3].metric("本轮新增", st.session_state.last_new_count)

if not os.path.exists(file_path):
    st.error(f"文件不存在: {file_path}")
    st.stop()

if not events:
    st.warning("当前窗口没有弹幕数据，请先运行爬虫或调大窗口秒数。")
else:
    rate_df = build_rate_df(events, window_sec)
    user_df = build_top_users_df(events, top_n)
    text_df = build_top_texts_df(events, top_n)
    latest_df = build_latest_df()

    top_cols = st.columns(2)
    with top_cols[0]:
        st.subheader("弹幕频率（每秒）")
        st.line_chart(rate_df, height=280)
    with top_cols[1]:
        st.subheader("活跃用户 Top")
        st.bar_chart(user_df.set_index("用户"), height=280)

    bottom_cols = st.columns(2)
    with bottom_cols[0]:
        st.subheader("高频弹幕 Top")
        st.bar_chart(text_df.set_index("弹幕"), height=280)
    with bottom_cols[1]:
        st.subheader("最新弹幕")
        st.dataframe(latest_df, use_container_width=True, height=280)

st.caption(
    f"已监听: {file_path} | 当前时间: {time.strftime('%H:%M:%S')} | 下次刷新: {refresh_ms} ms"
)
time.sleep(refresh_ms / 1000.0)
st.rerun()

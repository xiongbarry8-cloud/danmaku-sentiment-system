# 实时弹幕情感分析与运营监控系统

基于 **Kafka + PyFlink/Python + RoBERTa + MySQL + Hive + Streamlit** 的实时弹幕情感分析平台，支持从抖音直播间采集弹幕数据，进行实时 NLP 情感分析、关键词统计、窗口聚合与负面情绪预警，并通过可视化仪表板展示运营指标。

---

## 架构总览

```
┌──────────┐    ┌──────────┐    ┌──────────────┐    ┌──────────────┐    ┌────────────┐
│  采集层    │──→│  消息队列  │──→│  实时计算      │──→│   存储层       │──→│  可视化     │
│ Selenium  │    │  Kafka   │    │ Flink / Py   │    │ MySQL + Hive │    │ Streamlit  │
└──────────┘    └──────────┘    └──────────────┘    └──────────────┘    └────────────┘
```

### 数据流全链路

```
1. Selenium 爬虫注入 JS MutationObserver → 捕获抖音直播间弹幕
2. 每条弹幕 {user, text, time} → 序列化 JSON → Kafka danmaku_raw topic
3. Stream Processor 消费:
   - 文本清洗 (正则去除特殊字符)
   - 去重 (LRU 缓存 5000 条)
   - 分词 (jieba)
   - 停用词过滤 (单字/纯数字/停用词)
   - 情感分类 (RoBERTa + 规则引擎回退)
4. 30s 滚动窗口聚合:
   - 弹幕总数 / 正/负/中性占比 / 平均情感得分 / 活跃用户数
   - 关键词 TopK 统计
5. 结果写入:
   - MySQL (实时运营指标 + 弹幕明细)
   - Hive Parquet (数仓分层归档: ODS → DWD → DWS → ADS)
6. Streamlit Dashboard 读取 MySQL 实时展示
```

---

## 项目文件说明

### 核心模块

| 文件 | 功能 | 说明 |
|------|------|------|
| `config.py` | 全局配置 | Kafka 地址、MySQL 连接、NLP 模型、采集 URL、窗口参数、预警阈值等 |
| `kafka_producer.py` | 弹幕采集 + Kafka 生产 | Selenium + MutationObserver 实时抓取抖音直播弹幕，写入 Kafka |
| `stream_processor.py` | Python 流处理器 | Kafka Consumer → 清洗/去重 → 分词(NLP)→ 情感分析 → 窗口聚合 → MySQL/Hive |
| `flink_job.py` | PyFlink 流处理作业 | 课程报告核心，使用 Flink Table API + UDF 实现完整链式处理 |
| `dashboard_NLP.py` | 可视化仪表板 | Streamlit 实时看板，支持 MySQL / JSONL 双数据源 |
| `mysql_writer.py` | MySQL 操作封装 | 连接池管理 + 批量写入 + 查询接口 (10 个 API 函数) |
| `hive_writer.py` | Hive 模拟写入 | PyArrow Parquet 分区存储，模拟 ODS/DWD/DWS/ADS 四层数仓 |
| `run_pipeline.py` | 一键启动脚本 | 管理 Kafka / Consumer / Dashboard 进程生命周期 |

### 基础设施

| 文件 | 说明 |
|------|------|
| `docker-compose.yml` | Docker Compose 配置：Zookeeper + Kafka + MySQL 一键部署 |
| `db_schema.sql` | MySQL 建表语句：danmaku_detail, sentiment_metrics, keyword_stats, alert_log |
| `hive_schema.sql` | Hive 数仓 DDL：ods_danmaku, dwd_danmaku_clean, dws_sentiment_10min, ads_keyword_daily |
| `requirements.txt` | Python 依赖清单 |

### 工具文件

| 文件 | 说明 |
|------|------|
| `tiktok.py` | 原始 Selenium 爬虫脚本 |
| `crawler.py` | 备用爬虫 |
| `cookieget.py` | Cookie 获取工具 |
| `webS.py` | WebSocket 采集测试 |
| `dashboard.py` | 早期仪表板版本 |
| `test.jsonl` | 测试弹幕数据 (4728 条) |

### 数据目录

```
hive_warehouse/                         # 模拟 Hive 数仓
├── danmaku_ods.db/ods_danmaku/         # 贴源层 (ODS)
├── danmaku_dwd.db/dwd_danmaku_clean/   # 明细层 (DWD)
├── danmaku_dws.db/dws_sentiment_10min/ # 汇总层 (DWS)
└── danmaku_ads.db/ads_keyword_daily/   # 应用层 (ADS)
```

---

## 环境要求

### 基础环境

| 组件 | 版本要求 |
|------|----------|
| Python | >= 3.8 |
| Java | 8 或 11 (PyFlink / Kafka 依赖) |
| Chrome + ChromeDriver | Chrome 148+ (用于 Selenium 爬虫) |

### 中间件 (二选一)

**方式 A: Docker (推荐)**

```bash
docker-compose up -d
```

**方式 B: 本地安装**

- Kafka 3.6+ (需 Zookeeper)
- MySQL 8.0+

---

## 快速开始

### 1. 安装 Python 依赖

```bash
pip install -r requirements.txt
```

### 2. 启动基础设施

**Docker 方式:**
```bash
docker-compose up -d
```

**本地方式 (Windows):**
```bash
# MySQL
mysqld --initialize-insecure --datadir=<data_dir>
mysqld --defaults-file=my.ini

# Kafka (需先启动 Zookeeper)
zookeeper-server-start.bat config\zookeeper.properties
kafka-server-start.bat config\server.properties
```

### 3. 创建 Kafka Topics

```bash
kafka-topics.sh --create --topic danmaku_raw --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
kafka-topics.sh --create --topic danmaku_alert --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 4. 初始化 MySQL

```bash
mysql -u root -p < db_schema.sql
```

### 5. 修改配置

编辑 `config.py`，修改以下配置项：

```python
# Kafka
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

# MySQL
MYSQL_PASSWORD = "your_password"

# 模型 (可选，默认使用 RoBERTa)
SENTIMENT_MODEL_NAME = "uer/roberta-base-finetuned-jd-binary-chinese"

# 抖音直播间 URL
DOUYIN_LIVE_URL = "https://www.douyin.com/follow/live/xxxxx"

# 统计参数
WINDOW_SECONDS = 30          # 聚合窗口
NEGATIVE_THRESHOLD = 0.4     # 负面预警阈值
```

### 6. 启动全链路

```bash
# 一键启动
python run_pipeline.py start --all

# 或分步启动
python run_pipeline.py start --consumer     # 仅流处理器
python run_pipeline.py start --dashboard    # 仅仪表板

# 查看状态
python run_pipeline.py status

# 停止
python run_pipeline.py stop
```

### 7. 访问仪表板

启动后访问 Streamlit:
```
http://localhost:8501
```

仪表板功能：
- 实时弹幕滚动
- 情感分布饼图 / 柱状图
- 情感趋势折线图
- 关键词词云
- 窗口指标摘要（弹幕数、正/负/中性占比、情感均值、活跃用户）
- 活跃时段热力图
- 负面情绪预警告警
- 数据源切换 (MySQL / JSONL)

---

## MySQL 表结构

### danmaku_detail — 弹幕明细

| 字段 | 类型 | 说明 |
|------|------|------|
| id | BIGINT AUTO_INCREMENT | 主键 |
| ts | DOUBLE | 弹幕时间戳 |
| user | VARCHAR(128) | 用户名 |
| text | TEXT | 弹幕原文 |
| sentiment_score | DOUBLE | 情感得分 [0,1] |
| sentiment_label | VARCHAR(16) | 标签: 积极/中性/消极 |
| keywords | TEXT | 分词结果 |
| created_at | TIMESTAMP | 入库时间 |

### sentiment_metrics — 窗口统计指标

| 字段 | 类型 | 说明 |
|------|------|------|
| window_start | DOUBLE | 窗口起始时间戳 |
| window_end | DOUBLE | 窗口结束时间戳 |
| total_count | INT | 弹幕总数 |
| pos_ratio | DOUBLE | 正面情绪占比 |
| neg_ratio | DOUBLE | 负面情绪占比 |
| neu_ratio | DOUBLE | 中性情绪占比 |
| avg_sentiment | DOUBLE | 平均情感得分 |
| active_users | INT | 活跃用户数 |

### keyword_stats — 关键词统计

| 字段 | 类型 | 说明 |
|------|------|------|
| window_start | DOUBLE | 窗口起始时间戳 |
| keyword | VARCHAR(64) | 关键词 |
| frequency | INT | 词频 |
| sentiment_avg | DOUBLE | 该词平均情感得分 |

### alert_log — 预警记录

| 字段 | 类型 | 说明 |
|------|------|------|
| alert_time | DOUBLE | 告警时间戳 |
| metric | VARCHAR(64) | 触发指标名称 |
| value | DOUBLE | 指标值 |
| threshold | DOUBLE | 阈值 |
| message | TEXT | 告警消息 |

---

## Hive 数仓分层

| 层级 | 表名 | 说明 | 分区键 |
|------|------|------|--------|
| ODS | ods_danmaku | 贴源层，原始弹幕 | dt (日期) |
| DWD | dwd_danmaku_clean | 明细层，清洗后弹幕 | dt (日期) |
| DWS | dws_sentiment_10min | 汇总层，10分钟聚合 | dt (日期) |
| ADS | ads_keyword_daily | 应用层，每日关键词排行榜 | dt (日期) |

Parquet 文件使用标准 Hive 分区目录结构，可直接被 Hive/Spark 读取。

---

## NLP 技术栈

| 组件 | 技术 | 说明 |
|------|------|------|
| 分词 | jieba 0.42.1 | 中文分词，精确模式 |
| 停用词 | 自定义词表 | 单字/纯数字/无意义词过滤 |
| 情感分析 | RoBERTa (uer/roberta-base-finetuned-jd-binary-chinese) | 京东评论微调模型 |
| 规则回退 | 正/负向词表匹配 | 模型不可用时的保底方案 |
| 缓存 | OrderedDict LRU | 20000 条情感分析结果缓存 |

---

## 负面情绪预警机制

当 30 秒窗口内负面情绪占比超过阈值（默认 40%）时触发：

1. **控制台输出**: `[WARNING] 负面情绪占比 XX% 超过阈值`
2. **Kafka 告警**: 消息发送至 `danmaku_alert` topic
3. **MySQL 记录**: 写入 `alert_log` 表
4. **Dashboard 展示**: 仪表板指标卡显示预警状态

---

## 常用命令

```bash
# 环境检查
python run_pipeline.py check

# 单独启动爬虫 (写入 Kafka)
python kafka_producer.py

# 单独启动流处理器
python stream_processor.py

# 单独启动仪表板
streamlit run dashboard_NLP.py

# 查看 Kafka 消息
kafka-console-consumer.bat --topic danmaku_raw --bootstrap-server localhost:9092 --from-beginning

# 查询 MySQL 最新指标
mysql -u root -p danmaku_db -e "SELECT * FROM sentiment_metrics ORDER BY window_start DESC LIMIT 5"
```

---

## 验证方式

1. **基础设施**: `python run_pipeline.py check`
2. **Kafka 连通性**: 生产测试消息后用 console-consumer 查看
3. **MySQL 数据**: `SELECT * FROM sentiment_metrics ORDER BY window_start DESC LIMIT 5`
4. **Hive 数据**: 检查 `hive_warehouse/` 目录下 Parquet 文件
5. **Dashboard**: 访问 `http://localhost:8501`，确认数据实时更新
6. **预警测试**: 发送多条负面弹幕，观察控制台 WARNING 和 alert_log 表

---

## 课程报告

`flink_job.py` 为 PyFlink 流处理作业实现，使用 Table API 完成：

- Kafka Source Connector 读取 `danmaku_raw`
- UDF: jieba_tokenize / filter_stopwords / analyze_sentiment_flink
- 30s Tumbling Window 聚合
- JDBC Sink 写入 MySQL
- 负面预警输出到 Kafka `danmaku_alert`

需要 Java 11 环境，依赖 `apache-flink` 和 `apache-flink-libraries` 包。

---

## License

MIT License

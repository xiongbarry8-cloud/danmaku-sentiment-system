# ============================================================
# 全局配置 — 实时弹幕情感分析与运营监控系统
# ============================================================
import os

# -------------------- Kafka --------------------
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = "danmaku_raw"
KAFKA_TOPIC_ALERT = "danmaku_alert"
KAFKA_CONSUMER_GROUP = "danmaku_processor_group"
KAFKA_COMPRESSION = "gzip"

# -------------------- MySQL --------------------
MYSQL_HOST = os.environ.get("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "3306"))
MYSQL_USER = os.environ.get("MYSQL_USER", "root")
MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "danmaku123")
MYSQL_DATABASE = os.environ.get("MYSQL_DATABASE", "danmaku_db")
MYSQL_CHARSET = "utf8mb4"

# -------------------- Hive 模拟路径 --------------------
HIVE_WAREHOUSE_DIR = os.environ.get("HIVE_WAREHOUSE_DIR", os.path.join(os.path.dirname(__file__), "hive_warehouse"))

# -------------------- NLP 模型 --------------------
SENTIMENT_MODEL_NAME = "uer/roberta-base-finetuned-jd-binary-chinese"
TOKENIZER_NAME = "uer/roberta-base-finetuned-jd-binary-chinese"
DICT_PATH = os.environ.get("JIEBA_DICT_PATH", "")  # 自定义分词词典路径（可选）

# -------------------- 数据采集 --------------------
DOUYIN_LIVE_URL = "https://www.douyin.com/follow/live/6096197105?anchor_id=60241003767"
CHROME_USER_DATA_DIR = r"C:\Users\Barry\AppData\Local\Google\Chrome\User Data\Backup"
CHROME_PROFILE_NAME = "Default"
CHROMEDRIVER_PATH = r"D:\download\chromedriver-win64\chromedriver-win64\chromedriver.exe"

# -------------------- 统计参数 --------------------
WINDOW_SECONDS = 30               # 聚合窗口大小（秒）
TOP_K_KEYWORDS = 20               # 关键词 TopK
NEGATIVE_THRESHOLD = 0.4          # 负面情绪预警阈值（负评占比 > 该值触发告警）
SENTIMENT_CACHE_SIZE = 20000      # 情感分析缓存上限

# -------------------- 流处理器 --------------------
BATCH_SIZE = 64                   # 每批处理的弹幕数量
POLL_TIMEOUT_MS = 1000            # Kafka Consumer 拉取超时（毫秒）
MAX_CONSUMER_RETRIES = 5          # Consumer 断线重连最大次数

# -------------------- Dashboard --------------------
DASHBOARD_REFRESH_MS = 2000       # Streamlit 刷新间隔（毫秒）
DASHBOARD_WINDOW_SECONDS = 120    # Dashboard 默认统计窗口（秒）

# ============================================================
# Kafka Producer — Selenium 爬虫采集弹幕 → Kafka danmaku_raw topic
# 基于 tiktok.py 增强，支持 Kafka 生产、断线重连、gzip 压缩
# ============================================================
import json
import os
import time
import logging

from selenium import webdriver
from selenium.webdriver.chrome.service import Service

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

import config

logger = logging.getLogger(__name__)

# ================= 配置 =================
VIDEO_URL = config.DOUYIN_LIVE_URL
CHROME_USER_DATA = config.CHROME_USER_DATA_DIR
PROFILE_NAME = config.CHROME_PROFILE_NAME
CHROMEDRIVER_PATH = config.CHROMEDRIVER_PATH

JSONL_OUTPUT_FILE = "test.jsonl"          # 保留本地 JSONL 回退


# ================= Kafka Producer =================
def create_kafka_producer():
    """创建 Kafka Producer，支持断线重连"""
    for attempt in range(config.MAX_CONSUMER_RETRIES):
        try:
            producer = KafkaProducer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                compression_type=config.KAFKA_COMPRESSION,
                max_block_ms=10000,
                request_timeout_ms=5000,
                retries=3,
            )
            logger.info(f"Kafka Producer 已连接: {config.KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Kafka 不可用，重试 {attempt + 1}/{config.MAX_CONSUMER_RETRIES}...")
            time.sleep(3)
    logger.error("无法连接 Kafka，将仅使用本地 JSONL 文件")
    return None


# ================= 初始化浏览器 =================
def create_driver():
    options = webdriver.ChromeOptions()
    options.add_argument(f"--user-data-dir={CHROME_USER_DATA}")
    options.add_argument(f"--profile-directory={PROFILE_NAME}")

    # 反检测
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])

    # 先尝试本地 chromedriver，版本不匹配则用 webdriver_manager 自动下载
    if os.path.exists(CHROMEDRIVER_PATH):
        try:
            service = Service(CHROMEDRIVER_PATH)
            driver = webdriver.Chrome(service=service, options=options)
            driver.maximize_window()
            logger.info(f"使用本地 ChromeDriver: {CHROMEDRIVER_PATH}")
            return driver
        except Exception as e:
            logger.warning(f"本地 ChromeDriver 启动失败 ({e})，改用 webdriver_manager 自动下载...")

    from webdriver_manager.chrome import ChromeDriverManager
    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=options)
    driver.maximize_window()
    logger.info("使用 webdriver_manager 自动下载的 ChromeDriver")
    return driver


# ================= 注入 JS 监听 =================
def inject_js_listener(driver):
    js_code = """
    window.danmuQueue = [];

    const container = document.querySelector('div[class*="webcast-chatroom___list"]');

    if (!container) {
        console.log("未找到弹幕容器");
    } else {
        console.log("弹幕监听启动");

        const observer = new MutationObserver(function(mutations) {
            mutations.forEach(function(mutation) {
                mutation.addedNodes.forEach(function(node) {
                    try {
                        if (!node.querySelector) return;

                        const contentEl = node.querySelector('span[class*="content"]');
                        if (contentEl) {
                            let text = contentEl.innerText;

                            let username = "";
                            const spans = node.querySelectorAll("span");
                            for (let span of spans) {
                                if (span.className.includes("v8LY0gZF")) {
                                    if (span.childNodes.length > 0) {
                                        username = span.childNodes[0].nodeValue.trim();
                                    }
                                    break;
                                }
                            }

                            window.danmuQueue.push({
                                user: username,
                                text: text,
                                time: Date.now()
                            });
                        }
                    } catch (e) {}
                });
            });
        });

        observer.observe(container, {
            childList: true,
            subtree: true
        });
    }
    """
    driver.execute_script(js_code)


def fetch_danmu(driver):
    """从浏览器 JS 环境拉取弹幕队列"""
    return driver.execute_script("""
        const data = window.danmuQueue || [];
        window.danmuQueue = [];
        return data;
    """)


# ================= 发送到 Kafka + 本地回退 =================
def send_to_kafka(producer, data_list):
    """发送弹幕到 Kafka，同时写入本地 JSONL 回退"""
    if not data_list:
        return

    # 本地 JSONL 回退
    with open(JSONL_OUTPUT_FILE, "a", encoding="utf-8") as f:
        for item in data_list:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    # Kafka 生产
    if producer is not None:
        for item in data_list:
            try:
                future = producer.send(config.KAFKA_TOPIC_RAW, value=item)
                # 异步发送，不等待 ack
            except KafkaError as e:
                logger.error(f"Kafka 发送失败: {e}")


# ================= 主程序 =================
def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    driver = create_driver()
    driver.get(VIDEO_URL)

    print(">>> 等待页面加载...")
    time.sleep(3)

    inject_js_listener(driver)

    print(">>> 创建 Kafka Producer...")
    producer = create_kafka_producer()
    if producer:
        print(f">>> Kafka Producer 已就绪, topic={config.KAFKA_TOPIC_RAW}")
    else:
        print(">>> 未连接 Kafka，仅使用本地 JSONL 存储")

    print(">>> 开始采集弹幕...")

    while True:
        try:
            danmus = fetch_danmu(driver)

            if danmus:
                for d in danmus:
                    print(f"[{d['user']}] {d['text']}")
                send_to_kafka(producer, danmus)

            time.sleep(0.3)

        except KeyboardInterrupt:
            print("\n>>> 手动停止采集")
            break
        except Exception as e:
            print("异常:", e)
            time.sleep(1)

    if producer:
        producer.flush()
        producer.close()
    driver.quit()


if __name__ == "__main__":
    main()

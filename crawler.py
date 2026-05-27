import json
import time
from selenium import webdriver
from selenium.webdriver.chrome.service import Service

# ================= 配置 =================
VIDEO_URL = "https://www.douyin.com/follow/live/130206898427?anchor_id=345671530193628"

CHROME_USER_DATA = r"C:\Users\Barry\AppData\Local\Google\Chrome\User Data\Backup"
PROFILE_NAME = "Default"

CHROMEDRIVER_PATH = r"D:\download\chromedriver-win64\chromedriver-win64\chromedriver.exe"

OUTPUT_FILE = "test.jsonl"

# ================= 初始化浏览器 =================
def create_driver():
    options = webdriver.ChromeOptions()
    options.add_argument(f"--user-data-dir={CHROME_USER_DATA}")
    options.add_argument(f"--profile-directory={PROFILE_NAME}")

    # 反检测
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])

    service = Service(CHROMEDRIVER_PATH)

    driver = webdriver.Chrome(service=service, options=options)
    driver.maximize_window()
    return driver


# ================= 注入JS监听 =================
def inject_js_listener(driver):
    js_code = """
    window.danmuQueue = [];

    function startObserve() {
        const container = document.querySelector('div[class*="chatroom"]');

        if (!container) {
            console.log("❌ 未找到弹幕容器，重试...");
            setTimeout(startObserve, 2000);
            return;
        }

        console.log("✅ 弹幕监听启动");

        const observer = new MutationObserver(function(mutations) {
            mutations.forEach(function(mutation) {
                mutation.addedNodes.forEach(function(node) {

                    try {
                        if (!node.querySelector) return;

                        const contentEl = node.querySelector('span');

                        if (contentEl) {
                            let text = contentEl.innerText;

                            let username = "";
                            const spans = node.querySelectorAll("span");

                            if (spans.length > 0) {
                                username = spans[0].innerText.trim();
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

    startObserve();
    """
    driver.execute_script(js_code)


# ================= 获取弹幕 =================
def fetch_danmu(driver):
    return driver.execute_script("""
        const data = window.danmuQueue || [];
        window.danmuQueue = [];
        return data;
    """)


# ================= 存储 =================
def save_to_file(data_list):
    with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
        for item in data_list:
            f.write(json.dumps(item, ensure_ascii=False) + "\\n")


# ================= 主程序 =================
def main():
    driver = create_driver()
    driver.get(VIDEO_URL)

    print(">>> 等待页面加载...")
    time.sleep(5)

    inject_js_listener(driver)

    print(">>> 开始采集弹幕...")

    while True:
        try:
            danmus = fetch_danmu(driver)

            if danmus:
                for d in danmus:
                    print(f"[{d['user']}] {d['text']}")
                save_to_file(danmus)

            time.sleep(0.5)

        except Exception as e:
            print("异常:", e)
            time.sleep(2)


if __name__ == "__main__":
    main()
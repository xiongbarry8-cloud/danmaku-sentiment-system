import time
import json
import os
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

# ================= 配置 =================
VIDEO_URL = "https://www.douyin.com/follow/live/6096197105?anchor_id=60241003767"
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

    # 先尝试本地 chromedriver，版本不匹配则用 webdriver_manager 自动下载
    if os.path.exists(CHROMEDRIVER_PATH):
        try:
            service = Service(CHROMEDRIVER_PATH)
            driver = webdriver.Chrome(service=service, options=options)
            driver.maximize_window()
            print(f"使用本地 ChromeDriver: {CHROMEDRIVER_PATH}")
            return driver
        except Exception as e:
            print(f"本地 ChromeDriver 启动失败 ({e})，改用 webdriver_manager 自动下载...")

    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=options)
    driver.maximize_window()
    print("使用 webdriver_manager 自动下载的 ChromeDriver")
    return driver
# ================= 注入JS监听 =================
def inject_js_listener(driver):
    js_code = """
    window.danmuQueue = [];

    const container = document.querySelector('div[class*="webcast-chatroom___list"]');

    if (!container) {
        console.log("❌ 未找到弹幕容器");
    } else {
        console.log("✅ 弹幕监听启动");

        const observer = new MutationObserver(function(mutations) {
            mutations.forEach(function(mutation) {

                mutation.addedNodes.forEach(function(node) {

                    try {
                        if (!node.querySelector) return;

                        // 弹幕内容
                        const contentEl = node.querySelector('span[class*="content"]');

                        if (contentEl) {
                            let text = contentEl.innerText;

                            // 用户名（第一个span）
                            let username = "";
                            const spans = node.querySelectorAll("span");
                            for (let span of spans){
                                if (span.className.includes("v8LY0gZF")) {
                                    if (span.childNodes.length>0){
                                        username = span.childNodes[0].nodeValue.trim();  
                                    }
                                    
                                    break;}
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
            f.write(json.dumps(item, ensure_ascii=False) + "\n")


# ================= 主程序 =================
def main():
    driver = create_driver()
    driver.get(VIDEO_URL)

    print(">>> 等待页面加载...")
    time.sleep(2)   # ⚠️ 必须给够时间加载直播

    inject_js_listener(driver)

    print(">>> 开始采集弹幕...")

    while True:
        try:
            danmus = fetch_danmu(driver)

            if danmus:
                for d in danmus:
                    print(f"[{d['user']}] {d['text']}")

                save_to_file(danmus)

            time.sleep(0.3)

        except Exception as e:
            print("异常:", e)
            time.sleep(1)


# ================= 入口 =================
if __name__ == "__main__":
    main()
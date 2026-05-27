from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains
from webdriver_manager.chrome import ChromeDriverManager
import time

# ================= 配置 =================
COMMENT_TEXT = "尔比庄园你是最棒的"
VIDEO_URL = "https://live.douyin.com/615189692839?activity_name=&anchor_id=63871524957&banner_type=recommend&category_name=all&page_type=live_main_page&user_id=101676074385"
CHROME_USER_DATA = r"C:\Users\Barry\AppData\Local\Google\Chrome\User Data\Backup"
PROFILE_NAME = "Default"
WAIT_TIME = 20
SEND_INTERVAL = 1  # 每条评论间隔


# ================= 初始化浏览器 =================
def create_driver():
    options = webdriver.ChromeOptions()
    options.add_argument(f"--user-data-dir={CHROME_USER_DATA}")
    options.add_argument(f"--profile-directory={PROFILE_NAME}")
    options.add_argument("--disable-blink-features=AutomationControlled")
    driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)
    driver.maximize_window()
    return driver


# ================= 发送单条评论 =================
def send_single_comment(driver, text):
    try:
        # 等待页面完全加载
        time.sleep(0.1)

        # 先点击页面激活
        try:
            body = driver.find_element(By.TAG_NAME, "body")
            ActionChains(driver).move_to_element(body).click().perform()
            time.sleep(0.1)
        except:
            pass

        # 1. 定位输入框 - 使用更多选择器
        input_box = None
        input_selectors = [
            "div[contenteditable='true']",  # 原选择器
            "textarea",  # 也可能是textarea
            "div[data-placeholder*='说']",  # 包含"说"的占位符
            "div[placeholder*='说']",  # 包含"说"的placeholder
        ]

        for selector in input_selectors:
            try:
                elements = driver.find_elements(By.CSS_SELECTOR, selector)
                for element in elements:
                    if element.is_displayed() and element.is_enabled():
                        input_box = element
                        print(f"找到输入框: {selector}")
                        break
                if input_box:
                    break
            except:
                continue

        if not input_box:
            # 回退到原来的选择器
            input_box = WebDriverWait(driver, WAIT_TIME).until(
                EC.element_to_be_clickable((By.CSS_SELECTOR, "div[contenteditable='true']"))
            )

        # 点击输入框
        ActionChains(driver).move_to_element(input_box).click().perform()
        time.sleep(0.1)

        # 清空输入框
        try:
            input_box.clear()
        except:
            # 如果clear失败，用JavaScript清空
            driver.execute_script("arguments[0].innerText = '';", input_box)

        time.sleep(0.1)

        # 输入文本
        ActionChains(driver).move_to_element(input_box).click().send_keys(text).perform()
        time.sleep(0.1)

        # 2. 定位发送按钮 - 使用更多选择器
        send_element = None
        button_selectors = [
            "svg.webcast-chatroom___send-btn",  # SVG按钮本身
            "button:has(svg.webcast-chatroom___send-btn)",  # 包含这个SVG的button
            "button[class*='send']",  # class包含send的button
            "div[class*='send']",  # class包含send的div
        ]

        for selector in button_selectors:
            try:
                elements = driver.find_elements(By.CSS_SELECTOR, selector)
                for element in elements:
                    if element.is_displayed():
                        send_element = element
                        print(f"找到发送元素: {selector}")
                        break
                if send_element:
                    break
            except:
                continue

        if not send_element:
            # 回退到原来的选择器
            send_svg = WebDriverWait(driver, WAIT_TIME).until(
                EC.presence_of_element_located((By.CSS_SELECTOR, "svg.webcast-chatroom___send-btn"))
            )
            send_element = send_svg

        # 检查元素类型，如果是SVG，找其父级button
        if send_element.tag_name == "svg":
            try:
                # 查找父级button
                send_btn = send_element.find_element(By.XPATH, "..")
                if send_btn.tag_name == "button":
                    send_element = send_btn
                    print("使用SVG的父级button")
            except:
                # 如果没有父级button，就用SVG本身
                pass

        # 3. 使用鼠标点击发送按钮
        print("使用鼠标点击发送按钮...")

        # 确保按钮可见
        driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", send_element)
        time.sleep(0.1)

        # 使用ActionChains移动并点击
        actions = ActionChains(driver)

        # 方法1: 直接移动到元素并点击
        actions.move_to_element(send_element)
        actions.click()
        actions.perform()

        time.sleep(0.1)

        # 方法2: 如果方法1不生效，尝试模拟人类点击
        # 获取元素位置
        location = send_element.location
        size = send_element.size

        # 计算中心点
        x = location['x'] + size['width'] / 2
        y = location['y'] + size['height'] / 2

        # 使用相对移动并点击
        actions.reset_actions()
        actions.move_by_offset(x, y)
        actions.click()
        actions.perform()

        # 移开鼠标
        actions.reset_actions()
        actions.move_by_offset(-100, 0)
        actions.perform()

        print(f">>> 评论已发送: {text}")
        time.sleep(SEND_INTERVAL)

    except Exception as e:
        print("发送评论失败:", e)
        time.sleep(1)


# ================= 主循环 =================
def main_loop():
    driver = create_driver()
    driver.get(VIDEO_URL)

    print(">>> 等待页面加载完成...")
    time.sleep(1)  # 页面初始渲染

    try:
        while True:
            send_single_comment(driver, COMMENT_TEXT)
    except KeyboardInterrupt:
        print(">>> 手动停止循环")
    finally:
        driver.quit()


# ================= 主程序 =================
if __name__ == "__main__":
    main_loop()
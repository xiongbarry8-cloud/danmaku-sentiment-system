from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
import time

options = webdriver.ChromeOptions()
options.add_argument(r"--user-data-dir=C:/Users/Barry/AppData/Local/Google/Chrome/User Data/Backup")
options.add_argument(r"--profile-directory=Default")
options.add_argument("--disable-blink-features=AutomationControlled")
options.add_argument("--remote-debugging-port=9222")

driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)
driver.get("https://www.douyin.com/")

# 手动扫码登录或输入账号密码
time.sleep(60)  # 给自己一分钟登录

driver.quit()

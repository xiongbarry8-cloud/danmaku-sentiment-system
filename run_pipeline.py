#!/usr/bin/env python
# ============================================================
# 一键启动脚本 — 管理 Kafka / Consumer / Dashboard 生命周期
#
# 用法:
#   python run_pipeline.py start         # 启动所有组件
#   python run_pipeline.py start --consumer --dashboard  # 仅启动部分
#   python run_pipeline.py stop          # 停止所有
#   python run_pipeline.py status        # 查看状态
#   python run_pipeline.py check         # 环境检查
# ============================================================
import argparse
import os
import signal
import subprocess
import sys
import time
import json
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("run_pipeline")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PID_FILE = os.path.join(BASE_DIR, ".pipeline_pids.json")


def load_pids():
    if os.path.exists(PID_FILE):
        with open(PID_FILE, "r") as f:
            return json.load(f)
    return {}


def save_pids(pids):
    with open(PID_FILE, "w") as f:
        json.dump(pids, f, indent=2)


def clear_pids():
    if os.path.exists(PID_FILE):
        os.remove(PID_FILE)


def check_environment():
    """环境检查"""
    errors = []

    # Python 版本
    py_ver = sys.version_info
    logger.info(f"Python 版本: {py_ver.major}.{py_ver.minor}.{py_ver.micro}")
    if py_ver < (3, 8):
        errors.append("Python >= 3.8 required")

    # Docker (检查 Kafka + MySQL)
    try:
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True, text=True,
        )
        containers = result.stdout.strip().split("\n") if result.stdout.strip() else []
        if "danmaku-kafka" not in containers:
            errors.append("Kafka 容器 (danmaku-kafka) 未运行，请执行: docker-compose up -d")
        if "danmaku-mysql" not in containers:
            errors.append("MySQL 容器 (danmaku-mysql) 未运行，请执行: docker-compose up -d")
    except FileNotFoundError:
        errors.append("Docker 未安装或不在 PATH 中")

    # Python 依赖
    deps = ["kafka", "pymysql", "streamlit"]
    for dep in deps:
        try:
            __import__(dep.replace("-", "_"))
        except ImportError:
            errors.append(f"缺少 Python 包: {dep}，请 pip install -r requirements.txt")

    # 可选依赖
    optional_ok = []
    optional_deps = [("jieba", "jieba"), ("torch", "torch"), ("transformers", "transformers"),
                     ("pyarrow", "pyarrow"), ("wordcloud", "wordcloud")]
    for dep, pkg in optional_deps:
        try:
            __import__(dep)
            optional_ok.append(dep)
        except ImportError:
            logger.info(f"  可选包 {dep} 未安装 (不影响核心功能)")

    if errors:
        logger.error("=== 环境检查失败 ===")
        for e in errors:
            logger.error(f"  - {e}")
        return False

    logger.info("=== 环境检查通过 ===")
    logger.info(f"  可选包已安装: {', '.join(optional_ok)}")
    return True


def start_component(name, script, args=None):
    """启动单个 Python 组件，返回进程 PID"""
    cmd = [sys.executable, os.path.join(BASE_DIR, script)]
    if args:
        cmd.extend(args)

    logger.info(f"启动 {name}: {' '.join(cmd)}")

    proc = subprocess.Popen(
        cmd,
        cwd=BASE_DIR,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    # 非阻塞读取初始输出
    time.sleep(2)
    logger.info(f"  {name} PID={proc.pid}")

    return proc


def start(args):
    """启动指定组件"""
    pids = load_pids()

    if args.kafka or args.all:
        # Docker Compose 启动
        logger.info("Starting Kafka + MySQL via docker-compose...")
        subprocess.run(
            ["docker-compose", "-f", os.path.join(BASE_DIR, "docker-compose.yml"), "up", "-d"],
            cwd=BASE_DIR,
        )
        time.sleep(5)  # 等待服务就绪

    if args.consumer or args.all:
        if "consumer" in pids:
            logger.warning("Consumer 已在运行，先停止旧实例")
            stop_component("consumer", pids)
        proc = start_component("stream_processor", "stream_processor.py")
        pids["consumer"] = proc.pid
        save_pids(pids)

    if args.dashboard or args.all:
        if "dashboard" in pids:
            logger.warning("Dashboard 已在运行，先停止旧实例")
            stop_component("dashboard", pids)
        proc = start_component("dashboard", "dashboard_NLP.py")
        pids["dashboard"] = proc.pid
        save_pids(pids)

    save_pids(pids)
    logger.info("启动完成。PID 文件: " + PID_FILE)


def stop_component(name, pids):
    """停止单个组件"""
    if name in pids:
        pid = pids[name]
        try:
            os.kill(pid, signal.SIGTERM)
            logger.info(f"已停止 {name} (PID={pid})")
        except ProcessLookupError:
            logger.info(f"{name} 进程 (PID={pid}) 已不存在")
        except Exception as e:
            logger.error(f"停止 {name} 失败: {e}")
        del pids[name]


def stop(_args):
    """停止所有组件"""
    pids = load_pids()

    for name in list(pids.keys()):
        stop_component(name, pids)

    save_pids(pids)
    clear_pids()

    # 不自动停止 Docker 服务，保持基础设施运行
    logger.info("所有 Python 组件已停止")


def status(_args):
    """查看运行状态"""
    pids = load_pids()
    if not pids:
        logger.info("没有运行中的组件")
        return

    logger.info("=== 运行中的组件 ===")
    for name, pid in pids.items():
        try:
            os.kill(pid, 0)  # 检查进程是否存在
            logger.info(f"  {name}: PID={pid} [运行中]")
        except (ProcessLookupError, OSError):
            logger.info(f"  {name}: PID={pid} [已停止]")


def clean(_args):
    """清理 PID 文件"""
    clear_pids()
    logger.info("PID 文件已清理")


def main():
    parser = argparse.ArgumentParser(description="实时弹幕分析 Pipeline 管理")
    subparsers = parser.add_subparsers(dest="command", help="命令")

    # start
    p_start = subparsers.add_parser("start", help="启动组件")
    p_start.add_argument("--all", action="store_true", help="启动所有组件")
    p_start.add_argument("--kafka", action="store_true", help="启动 Kafka + MySQL (docker-compose)")
    p_start.add_argument("--consumer", action="store_true", help="启动流处理器")
    p_start.add_argument("--dashboard", action="store_true", help="启动 Streamlit Dashboard")

    # stop
    subparsers.add_parser("stop", help="停止所有 Python 组件")

    # status
    subparsers.add_parser("status", help="查看运行状态")

    # check
    subparsers.add_parser("check", help="环境检查")

    # clean
    subparsers.add_parser("clean", help="清理 PID 文件")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        return

    commands = {
        "start": (start, "Starting pipeline..."),
        "stop": (stop, "Stopping pipeline..."),
        "status": (status, "Checking pipeline status..."),
        "check": (check_environment, "Checking environment..."),
        "clean": (clean, "Cleaning up..."),
    }

    handler, _msg = commands[args.command]
    handler(args)


if __name__ == "__main__":
    main()

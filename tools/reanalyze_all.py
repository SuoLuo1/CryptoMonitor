#!/usr/bin/env python3
"""
批量重新分析所有历史警报
每批 200 条，避免超时
"""

import subprocess
import sys
import time
from pathlib import Path

BATCH_SIZE = 200
MAX_BATCHES = 40  # 最多处理 8000 条


def main():
    updater = Path(__file__).resolve().with_name("update_alert_outcomes.py")
    print("🔄 开始批量重新分析所有历史警报...\n")

    for i in range(1, MAX_BATCHES + 1):
        print(f"\n{'='*60}")
        print(f"📦 批次 {i}/{MAX_BATCHES}")
        print(f"{'='*60}\n")

        # 运行分析
        result = subprocess.run(
            [sys.executable, "-X", "utf8", str(updater), str(BATCH_SIZE)],
            check=True,
            capture_output=True,
            encoding="utf-8",
            timeout=90,
        )

        # 显示结果
        lines = result.stdout.strip().split('\n')
        for line in lines[-6:]:  # 显示最后 6 行
            print(line)

        # 检查是否还有数据
        if "已更新 0/0 条" in result.stdout or "暂无待分析的警报" in result.stdout:
            print("\n✅ 所有警报已分析完成！")
            break

        # 间隔 1 秒
        time.sleep(1)

    print("\n" + "="*60)
    print("✅ 批量处理完成！")
    print("="*60)


if __name__ == "__main__":
    main()

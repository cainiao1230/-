"""
定时清理工具模块
包含各种数据库表的定期清理任务
"""
import asyncio
from datetime import datetime, timedelta
from sqlalchemy import delete

from .db import AsyncSessionLocal
from .models import ServerKeyRelation, UserDecryptLog, ServerKeygenBusyLog


async def cleanup_old_server_keys(db_session):
    """
    清理 server_key_relation 表中过期（30天前）的数据
    """
    threshold_date = datetime.now() - timedelta(days=30)
    await db_session.execute(
        delete(ServerKeyRelation).where(ServerKeyRelation.decrypt_time < threshold_date)
    )
    await db_session.commit()


async def daily_cleanup_task():
    """
    每天凌晨前1秒自动清理 server_key_relation 表中过期（30天前）数据
    """
    while True:
        now = datetime.now()
        # 计算距离明天凌晨0点0分0秒还有多少秒
        tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        seconds_until_midnight = (tomorrow - now).total_seconds()
        # 提前1秒
        sleep_seconds = max(0, seconds_until_midnight - 1)
        print(f"[定时清理] 距离下次清理还有 {sleep_seconds} 秒")
        await asyncio.sleep(sleep_seconds)
        try:
            async with AsyncSessionLocal() as db_session:
                await cleanup_old_server_keys(db_session)
            print(f"[定时清理] {datetime.now()} 已完成 server_key_relation 30天数据清理")
        except Exception as e:
            print(f"[定时清理] 清理 server_key_relation 失败: {e}")
        # 等待1秒，确保不会重复清理
        await asyncio.sleep(1)


async def cleanup_old_user_decrypt_log(db_session):
    """
    清理 user_decrypt_log 表中过期（3天前）的数据
    """
    threshold_date = datetime.now() - timedelta(days=3)
    await db_session.execute(
        delete(UserDecryptLog).where(UserDecryptLog.decrypt_time < threshold_date)
    )
    await db_session.commit()


async def daily_cleanup_user_decrypt_log_task():
    """
    每天凌晨前1秒自动清理 user_decrypt_log 表中过期（3天前）数据
    """
    while True:
        now = datetime.now()
        # 计算距离明天凌晨0点0分0秒还有多少秒
        tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        seconds_until_midnight = (tomorrow - now).total_seconds()
        # 提前1秒
        sleep_seconds = max(0, seconds_until_midnight - 1)
        print(f"[定时清理] 距离下次 user_decrypt_log 清理还有 {sleep_seconds} 秒")
        await asyncio.sleep(sleep_seconds)
        try:
            async with AsyncSessionLocal() as db_session:
                await cleanup_old_user_decrypt_log(db_session)
            print(f"[定时清理] {datetime.now()} 已完成 user_decrypt_log 3天数据清理")
        except Exception as e:
            print(f"[定时清理] 清理 user_decrypt_log 失败: {e}")
        # 等待1秒，确保不会重复清理
        await asyncio.sleep(1)


async def cleanup_old_server_keygen_busy_log(db_session):
    """
    清理 server_keygen_busy_log 表中过期（2天前）的数据，只保留昨天和今天的数据
    """
    threshold_date = datetime.now() - timedelta(days=2)
    await db_session.execute(
        delete(ServerKeygenBusyLog).where(ServerKeygenBusyLog.busy_time < threshold_date)
    )
    await db_session.commit()


async def daily_cleanup_server_keygen_busy_log_task():
    """
    每天凌晨前1秒自动清理 server_keygen_busy_log 表中过期（2天前）数据
    """
    while True:
        now = datetime.now()
        tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        seconds_until_midnight = (tomorrow - now).total_seconds()
        sleep_seconds = max(0, seconds_until_midnight - 1)
        print(f"[定时清理] 距离下次 server_keygen_busy_log 清理还有 {sleep_seconds} 秒")
        await asyncio.sleep(sleep_seconds)
        try:
            async with AsyncSessionLocal() as db_session:
                await cleanup_old_server_keygen_busy_log(db_session)
            print(f"[定时清理] {datetime.now()} 已完成 server_keygen_busy_log 2天数据清理")
        except Exception as e:
            print(f"[定时清理] 清理 server_keygen_busy_log 失败: {e}")
        await asyncio.sleep(1)


# 使用说明：
# 在主入口（如 worker_loop 启动前）加上：
# asyncio.create_task(daily_cleanup_task())
# asyncio.create_task(daily_cleanup_user_decrypt_log_task())
# asyncio.create_task(daily_cleanup_server_keygen_busy_log_task())
# 这样服务只需启动一次，每天凌晨前1秒自动清理相应表，无需人工干预。

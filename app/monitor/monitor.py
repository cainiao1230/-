import asyncio
import datetime
import json
from typing import List, Optional

from sqlalchemy import select

from app.db import AsyncSessionLocal
from app.models import ServerStats
from app.config import settings
from app.runtime import logger


_sms_client = None


def _get_sms_client():
    global _sms_client
    if _sms_client is not None:
        return _sms_client
    if not settings.sms_access_key_id or not settings.sms_access_key_secret:
        logger.warning("阿里云短信 AccessKey 未配置，短信告警不可用")
        return None
    try:
        from alibabacloud_dysmsapi20170525.client import Client
        from alibabacloud_tea_openapi.models import Config

        config = Config(
            access_key_id=settings.sms_access_key_id,
            access_key_secret=settings.sms_access_key_secret,
            endpoint="dysmsapi.aliyuncs.com",
        )
        _sms_client = Client(config)
        return _sms_client
    except Exception as e:
        logger.error(f"阿里云短信客户端初始化失败: {e}")
        return None


async def send_alert_sms(**template_vars):
    if not settings.sms_enabled:
        logger.warning(f"【短信告警未启用】{template_vars}")
        return

    client = _get_sms_client()
    if client is None:
        logger.warning(f"【短信客户端不可用】{template_vars}")
        return

    if not settings.sms_phone_numbers:
        logger.warning("短信告警手机号未配置")
        return

    try:
        from alibabacloud_dysmsapi20170525 import models as sms_models

        template_param = json.dumps(template_vars, ensure_ascii=False)

        request = sms_models.SendSmsRequest(
            phone_numbers=settings.sms_phone_numbers,
            sign_name=settings.sms_sign_name,
            template_code=settings.sms_template_code,
            template_param=template_param,
        )

        response = await asyncio.to_thread(client.send_sms, request)

        if response.body and response.body.code == "OK":
            logger.info(f"短信告警发送成功: {template_vars}")
        else:
            code = response.body.code if response.body else "Unknown"
            msg = response.body.message if response.body else "Unknown"
            logger.error(f"短信告警发送失败: code={code}, message={msg}")
    except Exception as e:
        logger.error(f"短信告警发送异常: {e}")


class ServerHeartbeatMonitor:
    def __init__(self):
        self.interval = 60  # 每分钟检查一次
        self.timeout_threshold = 5 * 60
        self.alert_cooldown = 5 * 60
        self.alerted_servers = {}

    async def start(self):
        print("服务器心跳监控器已启动...")
        print(f"配置：超过{self.timeout_threshold//60}分钟未成功解密将触发告警，同一服务器告警间隔{self.alert_cooldown//60}分钟, 每天7点到22点发送短信告警,每{self.interval}秒检查一次")
        while True:
            try:
                await self.check_servers()
            except Exception as e:
                logger.error(f"监控循环发生异常: {e}")
            await asyncio.sleep(self.interval)

    async def check_servers(self):
        try:
            async with AsyncSessionLocal() as db:
                result = await db.execute(
                    select(ServerStats).where(ServerStats.flag == 1)
                )
            servers: List[ServerStats] = result.scalars().all()
            current_time = datetime.datetime.now()
            beijing_now = current_time.astimezone(datetime.timezone(datetime.timedelta(hours=8)))
            current_hour = beijing_now.hour
            in_alert_window = 7 <= current_hour < 22

            for server in servers:
                if not server.last_key_success_time:
                    continue
                time_diff = (current_time - server.last_key_success_time).total_seconds()
                hours = int(time_diff) // 3600
                minutes = (int(time_diff) % 3600) // 60

                if time_diff > self.timeout_threshold:
                    logger.warning(f"服务器 {server.ip} 已中断 {hours}小时{minutes}分（超过阈值{self.timeout_threshold // 60}分钟）")
                    last_alert = self.alerted_servers.get(server.id, 0)
                    time_since_alert = (current_time - datetime.datetime.fromtimestamp(last_alert)).total_seconds() if last_alert else float('inf')
                    if time_since_alert >= self.alert_cooldown:
                        log_msg = (
                            f"【服务器解密异常告警】\n"
                            f"服务器IP: {server.ip}\n"
                            f"最后成功时间: {server.last_key_success_time}\n"
                            f"已中断时长: {hours}小时{minutes}分\n"
                            f"请及时检查服务器状态！\n"
                        )
                        logger.error(log_msg)
                        if in_alert_window:
                            await send_alert_sms(name=server.ip, time_diff=f"{hours}小时{minutes}分")
                        self.alerted_servers[server.id] = current_time.timestamp()
                else:
                    if server.id in self.alerted_servers:
                        del self.alerted_servers[server.id]

        except Exception as e:
            logger.error(f"检查服务器状态时出错: {e}")


monitor = ServerHeartbeatMonitor()

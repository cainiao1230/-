import os
import json
from pydantic import BaseModel
from typing import List, Dict


class ServerConfig(BaseModel):
    """单台服务器配置"""
    url: str                    # 服务器URL
    username: str               # 登录账号
    password: str               # 登录密码
    db_id: int | None = None    # 对应 server_stats.id（可选，环境变量配置时通常为空）


class Settings(BaseModel):
    mysql_dsn: str = os.getenv(
        "MYSQL_DSN",
        "mysql+aiomysql://root:password@127.0.0.1:3306/decrypt-serve-admin",
    )
    redis_url: str = os.getenv("REDIS_URL", "redis://:password@127.0.0.1:6379/0")
    admin_token: str = os.getenv("ADMIN_TOKEN", "change-me-in-production")
    b_max_concurrency: int = int(os.getenv("B_MAX_CONCURRENCY", "200"))  # 打B的最大并发，匹配速率限制
    b_rate_limit: int = int(os.getenv("B_RATE_LIMIT", "200"))  # 打B的每秒请求数限制
    queue_wait_timeout: int = int(os.getenv("QUEUE_WAIT_TIMEOUT", "60"))  # 队列等待超时1分钟，避免长时间堆积
    max_queue_size: int = int(os.getenv("MAX_QUEUE_SIZE", "200"))  # 队列最大长度
    aes_key: str = os.getenv("AES_KEY", "")
    aes_iv: str = os.getenv("AES_IV", "")
    jwt_secret_key: str = os.getenv("JWT_SECRET_KEY", "")

    # 调试日志：是否打印每次请求的数据包解析摘要（生产环境建议关闭）
    # 负载均衡配置：多服务器列表（JSON格式）
    # 格式：[{"url": "https://server1.com", "username": "user1", "password": "pass1"}, ...]
    # 示例环境变量：
    servers_config: str = os.getenv(
        "SERVERS_CONFIG",
        '[{"url":"https://example1.com","username":"admin","password":"pass1"},{"url":"https://example2.com","username":"user","password":"pass2"}]'
    )
    
    # 服务器繁忙超时时间（秒），处理密钥包时设置
    server_busy_timeout: int = int(os.getenv("SERVER_BUSY_TIMEOUT", "36"))
    
    # Token刷新间隔（小时）
    token_refresh_hours: int = int(os.getenv("TOKEN_REFRESH_HOURS", "23"))
    
    # 阿里云短信告警配置
    sms_access_key_id: str = os.getenv("SMS_ACCESS_KEY_ID", "")
    sms_access_key_secret: str = os.getenv("SMS_ACCESS_KEY_SECRET", "")
    sms_sign_name: str = os.getenv("SMS_SIGN_NAME", "")
    sms_template_code: str = os.getenv("SMS_TEMPLATE_CODE", "")
    sms_phone_numbers: str = os.getenv("SMS_PHONE_NUMBERS", "")
    sms_enabled: bool = os.getenv("SMS_ENABLED", "false").lower() == "true"
    
    @property
    def server_list(self) -> List[ServerConfig]:
        """解析服务器配置列表"""
        try:
            configs = json.loads(self.servers_config)
            return [ServerConfig(**cfg) for cfg in configs]
        except Exception as e:
            print(f"  解析服务器配置失败: {e}，使用默认配置")
            return [ServerConfig(
                url="https://example.com",
                username="admin",
                password="password"
            )]
    @property
    def server_url_list(self) -> List[str]:
        """获取服务器URL列表（兼容性）"""
        return [s.url for s in self.server_list]
settings = Settings()

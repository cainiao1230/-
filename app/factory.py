import asyncio
from .cleanup_utils import daily_cleanup_server_keygen_busy_log_task
import httpx
from fastapi import FastAPI
import redis.asyncio as redis
from sqlalchemy import select

from .config import settings, ServerConfig
from . import runtime
from .routes.task_routes import router as task_router
from .routes.user_routes import router as user_router
from .cleanup_utils import (
    daily_cleanup_task,
    daily_cleanup_user_decrypt_log_task,
    daily_cleanup_server_keygen_busy_log_task
)
from .worker import worker_loop
from .rate_limiter import TokenBucketRateLimiter
from .load_balancer import init_servers, reload_servers, get_load_balancer_stats
from .db import engine, AsyncSessionLocal
from .models import ServerStats
from app.monitor.monitor import monitor

async def _ensure_redis_writable(client: redis.Redis) -> None:
    """启动时快速检查 Redis 是否可写；若连到只读副本则直接报错提示改 REDIS_URL。"""
    try:
        info = await client.info("replication")
    except Exception:
        # 有些云/代理会禁用 INFO replication；这里不拦截，避免误伤。
        return

    role = (info or {}).get("role")
    if role in ("slave", "replica"):
        raise RuntimeError(
            "REDIS_URL is pointing to a read-only Redis replica. "
            "Please update REDIS_URL to point to the writable master/primary endpoint."
        )


def _describe_redis_target(client: redis.Redis) -> str:
    """返回 Redis 连接目标的简短描述（不包含密码）。"""
    try:
        kwargs = getattr(getattr(client, "connection_pool", None), "connection_kwargs", {}) or {}
        host = kwargs.get("host")
        port = kwargs.get("port")
        db = kwargs.get("db")
        if host is not None and port is not None:
            return f"{host}:{port} db={db}"
        if "path" in kwargs:
            return f"unix://{kwargs.get('path')} db={db}"
    except Exception:
        pass
    return "(unknown)"


def _normalize_server_url(ip_or_url: str, protocol: str) -> str:
    """将数据库中的ip字段标准化为可请求URL。
    - https 协议不带 5000 端口
    - http 协议必须带 5000 端口（如未指定则自动补全）
    """
    value = (ip_or_url or "").strip()
    if value.startswith("http://") or value.startswith("https://"):
        # 已经是完整URL，按协议规则处理端口
        if value.startswith("https://"):
            # https，去掉 :5000
            if value.endswith(":5000"):
                return value[:-5]
            return value
        elif value.startswith("http://"):
            # http，必须带 :5000
            if ":" not in value[7:]:
                return value + ":5000"
            return value

    scheme = protocol.lower() if protocol else "https"
    # 只IP或域名，按协议拼接
    if scheme == "https":
        return f"https://{value}"
    else:
        # http 必须带 5000 端口
        if ":" not in value:
            return f"http://{value}:5000"
        return f"http://{value}"


async def _load_server_configs_from_db() -> list[ServerConfig]:
    """从server_stats表读取服务器配置（启动时读取一次）。"""
    async with AsyncSessionLocal() as db:
        res = await db.execute(
            select(ServerStats)
            .where(ServerStats.flag == 1)
            .order_by(ServerStats.id.asc())
        )
        rows = res.scalars().all()

    return [
        ServerConfig(
            url=_normalize_server_url(row.ip, row.protocol),
            username=row.username,
            password=row.password,
            db_id=row.id,
        )
        for row in rows
    ]


async def _reload_servers_from_db() -> None:
    """从数据库重载服务器列表，并同步到负载均衡模块。"""
    if runtime.reload_lock is None:
        runtime.reload_lock = asyncio.Lock()

    async with runtime.reload_lock:
        db_server_configs = await _load_server_configs_from_db()
        if not db_server_configs:
            print("⚠️  收到重载信号，但数据库无服务器配置，忽略")
            return

        reload_servers(db_server_configs)


async def _redis_reload_listener() -> None:
    """订阅 Redis channel `fastapi:reload`，收到任意消息触发服务器重载。"""
    if not runtime.redis_client:
        print("Redis client not initialized, reload listener not started")
        return

    channel = "fastapi:reload"
    print(f"📡 Redis reload listener subscribing: {channel}")

    while True:
        pubsub = runtime.redis_client.pubsub()
        runtime.reload_pubsub = pubsub
        try:
            await pubsub.subscribe(channel)
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is not None:
                    print(f"🔔 收到重载信号: channel={channel}")
                    await _reload_servers_from_db()

                await asyncio.sleep(0.05)

        except asyncio.CancelledError:
            break
        except Exception as e:
            # 连接抖动/Redis重启等情况：等待后自动重连
            print(f"⚠️  Redis reload listener error: {e} (will retry)")
            await asyncio.sleep(1)
        finally:
            try:
                await pubsub.unsubscribe(channel)
            except Exception:
                pass
            try:
                await pubsub.close()
            except Exception:
                pass
            runtime.reload_pubsub = None

    print("📴 Redis reload listener stopped")


def create_app() -> FastAPI:
    app = FastAPI(title="Load-Balance FastAPI", version="1.0.0",docs_url="/dxveg4t345q")
    @app.on_event("startup")
    async def on_startup():
        import logging
        logging.getLogger("uvicorn.access").setLevel(logging.WARNING)

        runtime.redis_client = redis.from_url(settings.redis_url, decode_responses=True)
        try:
            info = await runtime.redis_client.info("replication")
            role = (info or {}).get("role")
        except Exception:
            role = "unknown"
        print(f"✅ Redis connected: {_describe_redis_target(runtime.redis_client)} role={role}")
        await _ensure_redis_writable(runtime.redis_client)
        runtime.reload_lock = asyncio.Lock()
        # HTTP客户端优化配置：
        # - http2=True: 启用HTTP/2多路复用（如果服务器支持，可大幅减少连接数和延迟）
        # - verify=False: 禁用SSL证书验证（内网环境）
        # - follow_redirects=False: 不自动跟随重定向
        runtime.http_b_client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0), 
            verify=False, 
            follow_redirects=False,
            http2=True,  # 启用HTTP/2多路复用
            limits=httpx.Limits(
                max_connections=500,          # 总连接池上限
                max_keepalive_connections=100, # 保活连接数
                keepalive_expiry=15.0         # 保活超时（秒），缩短以减少复用已关闭连接的概率
            )
        )
        runtime.b_concurrency_sema = asyncio.Semaphore(settings.b_max_concurrency)
        runtime.b_rate_limiter = TokenBucketRateLimiter(settings.b_rate_limit)
        
        # 初始化负载均衡服务器列表（优先从数据库读取，只在启动时读取一次）
        db_server_configs = await _load_server_configs_from_db()
        if not db_server_configs:
            raise RuntimeError("数据库中无服务器配置，启动失败！请先在 server_stats 表中添加服务器。")
        server_configs = db_server_configs
        print(f"✅ 已从数据库加载 {len(server_configs)} 台服务器配置")
        init_servers(server_configs)

        # 启动时预获取所有服务器的Token
        from .load_balancer import get_all_servers
        from .worker import get_valid_token_for_server
        all_servers = get_all_servers()
        token_ok, token_fail = 0, 0
        for s in all_servers:
            try:
                await get_valid_token_for_server(s)
                token_ok += 1
            except Exception as e:
                token_fail += 1
                print(f"⚠️ 服务器 {s.idx} ({s.url}) 预获取Token失败: {e}")
        print(f"🔑 Token预获取完成: 成功 {token_ok}, 失败 {token_fail}")
        
        # 不在启动时自动创建 task 表（任务不需要存 MySQL）
        # 若需要创建表请使用迁移工具（Alembic）或在此处明确调用
        # 启动Worker并发处理密钥包任务
        # 队列中只有密钥包，Worker数量与服务器数量匹配即可
        server_count = len(server_configs)
        worker_count = max(server_count, 2)  # 至少2个Worker
        app.state.workers = [
            asyncio.create_task(worker_loop())
            for _ in range(worker_count)
        ]
        print(f"🚀 启动了 {worker_count} 个Worker并发处理任务")

        # 启动每日定时清理任务（保存引用，shutdown时一并取消）
        app.state.workers.append(asyncio.create_task(daily_cleanup_task()))
        app.state.workers.append(asyncio.create_task(daily_cleanup_user_decrypt_log_task()))
        app.state.workers.append(asyncio.create_task(daily_cleanup_server_keygen_busy_log_task()))

        # Redis Pub/Sub 监听服务器变更重载信号
        runtime.reload_listener_task = asyncio.create_task(_redis_reload_listener())
        app.state.workers.append(runtime.reload_listener_task)

        # 启动服务器运行状态监控器
        app.state.workers.append(asyncio.create_task(monitor.start()))
    @app.on_event("shutdown")
    async def on_shutdown():
        # 1. 先取消所有Worker任务
        workers = getattr(app.state, "workers", [])
        for worker in workers:
            worker.cancel()
        
        # 2. 等待所有Worker停止（最多等待2秒）
        if workers:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*workers, return_exceptions=True),
                    timeout=2.0
                )
            except asyncio.TimeoutError:
                print("Workers停止超时，强制关闭")
        

        # 4. 释放数据库连接池（必须在事件循环关闭前执行，否则 aiomysql __del__ 报错）
        await engine.dispose()

        # 5. 最后关闭Redis连接
        if runtime.redis_client:
            await runtime.redis_client.close()

        # 6. 等待所有异步清理任务完成，防止 aiomysql __del__ 报错
        await asyncio.sleep(0.1)

    app.include_router(task_router)
    app.include_router(user_router)

    @app.get("/")
    async def root():
        return {"service": "Load-Balance FastAPI", "status": "ok"}
    
    @app.get("/api/server/stats")
    async def lb_stats():
        """获取负载均衡统计信息"""
        return await get_load_balancer_stats()

    return app

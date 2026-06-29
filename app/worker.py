import asyncio
import json
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import update, delete, select

from .config import settings
from .db import AsyncSessionLocal
from .models import SysUser, ServerStats, ServerKeyRelation, UserDecryptLog, ServerKeygenBusyLog
from . import runtime
from .load_balancer import (
    on_keygen_result,
    get_server,
    get_server_by_db_id,
    set_server_busy,
    add_key_to_cache,
    find_key_in_cache,
    ServerInfo
)

async def get_valid_token_for_server(server: ServerInfo) -> str:
    """
    获取指定服务器的有效JWT Token，23小时自动刷新
    
    Args:
        server: 服务器信息对象
    
    Returns:
        有效的JWT Token
    """
    # 检查是否需要刷新Token
    if server.need_refresh_token():
        print(f" 刷新服务器 {server.idx} ({server.url}) 的Token...")
        
        # 调用该服务器的登录API获取新Token
        try:
            login_url = f"{server.url}/api/login"
            resp = await runtime.http_b_client.get(
                login_url,
                params={"username": server.username, "password": server.password},
                timeout=30
            )

            # 认证失败：通常是账号密码错误、账号被禁用、或网关策略限制
            if resp.status_code in (401, 403):
                body_preview = (resp.text or "")[:300]
                print(
                    f" 服务器 {server.idx} 登录认证失败: HTTP {resp.status_code}"
                    f" url={login_url}, username={server.username}, body={body_preview}"
                )
                # 统一按维护/不可用处理（上层会返回 503 + 维护提示）
                raise RuntimeError("SERVER_MAINTENANCE")
            
            # 检查是否被重定向（301/302），说明服务器强制要求HTTPS
            if resp.status_code in (301, 302, 303, 307, 308):
                redirect_location = resp.headers.get("Location", "")
                print(f"  服务器 {server.idx} 返回重定向: {resp.status_code} -> {redirect_location}")
                raise Exception(f"服务器配置错误: URL应该使用HTTPS而不是HTTP (当前: {server.url})")
            
            resp.raise_for_status()
            data = resp.json()
            
            print(f" 服务器 {server.idx} 登录响应: success={data.get('success')}, msg='{data.get('msg')}'")
            
            if data.get("success") and "data" in data and "token" in data["data"]:
                server.update_token(data["data"]["token"])
                print(f" 服务器 {server.idx} Token刷新成功")
                print(f" Token: {server.token[:50]}...")
            else:
                error_msg = f"登录失败: {data.get('msg', 'Unknown error')}"
                print(f" 服务器 {server.idx} {error_msg}")
                raise Exception(error_msg)
                
        except Exception as e:
            print(f" 服务器 {server.idx} 获取Token失败: {e}")
            raise Exception(f"服务器 {server.idx} Token获取失败")
    
    if server.token is None:
        raise Exception(f"服务器 {server.idx} Token为空")
    
    return server.token


async def server_request_with_token_retry(server: ServerInfo, url: str, params: dict, timeout=30, max_retry=3):
    """
    请求指定服务器，遇到token失效时自动刷新token并重试一次。
    
    Args:
        server: 目标服务器信息
        url: 请求URL
        params: 请求参数,传进来的时候是已经有hex了
        timeout: 超时时间
        max_retry: 最大重试次数
    
    检测token失效的条件：
    1. HTTP状态码为401
    2. 响应中包含token相关错误信息
    """
    import httpx
    import httpcore
    for attempt in range(max_retry + 1):
        # 获取该服务器的有效token（内部有缓存，过期才刷新）
        token = await get_valid_token_for_server(server)

        # 直接在params上设置token，避免每次复制字典
        params["token"] = token

        try:
            response = await runtime.http_b_client.get(url, params=params, timeout=timeout)
        except httpx.TransportError as te:
            if attempt < max_retry:
                #print(f"[连接异常] 服务器 {server.idx} TransportError（将重试）: {te}")
                continue
            print(f"[连接异常] 服务器 {server.idx} TransportError（已耗尽重试）: {te}\n  URL: {url}")
            raise
        except httpcore.NetworkError as ne:
            print(f"[网络异常] 服务器 {server.idx} NetworkError: {ne}\n  URL: {url}\n  params: {params}")
            raise
        except Exception as e:
            print(f"[未知异常] 服务器 {server.idx} 请求失败: {e}\n  URL: {url}\n  params: {params}")
            raise

        # 检测是否token失效
        is_token_invalid = False

        # 条件1: HTTP 401
        if response.status_code == 401:
            is_token_invalid = True
            print(f" 服务器 {server.idx} 检测到401错误，token可能失效")

        # 条件2: 响应中包含token错误
        elif response.status_code == 200:
            try:
                result = response.json()
                if isinstance(result, dict):
                    msg = str(result.get("msg", "")).lower()
                    if "token" in msg and ("invalid" in msg or "expired" in msg or "失效" in msg):
                        is_token_invalid = True
                    #    print(f"服务器 {server.idx} 响应中包含token失效信息: {result.get('msg')}")
            except Exception as ex:
                print(f" 服务器 {server.idx} 响应解析异常: {ex}")
                pass

        # 如果token失效且还有重试次数，则刷新token并重试
        if is_token_invalid and attempt < max_retry:
            print(f" 服务器 {server.idx} Token失效，强制刷新并重试... (尝试 {attempt + 1}/{max_retry + 1})")
            server.invalidate_token()
            continue

        # 否则返回响应
        return response

    return response


async def worker_loop():
    """
    工作线程主循环，从优先级队列中获取并处理任务
    
    使用Redis有序集合(sorted set)的ZPOPMIN命令获取分数最小（优先级最高）的任务
    """
    print(" Worker started!")
    if not runtime.redis_client:
        print("Redis client not initialized")
        return
    
    queue_key = "queue:priority"
    
    try:
        while True:
            try:
                # 使用ZPOPMIN获取分数最小（优先级最高）的任务
                result = await runtime.redis_client.zpopmin(queue_key, 1)
                
                if result:
                    # result格式: [(member, score)]
                    item, score = result[0]
                    job = json.loads(item)
                    #print(f" Got job from queue: {job.get('task_id')}")
                    
                    # 直接处理任务
                    await process_job(job)
                else:
                    # 队列为空，短暂等待后再检查
                    await asyncio.sleep(0.01)
                    
            except asyncio.CancelledError:
                # Worker被取消，正常退出
                print("Worker正常停止")
                break
            except Exception as e:
                # 出现异常时等待后继续
                error_str = str(e)
                print(f"  Worker loop error: {error_str}")
                
                # 简单退避策略
                await asyncio.sleep(1)
    except asyncio.CancelledError:
        # 外层捕获取消信号
        print("Worker正常停止")
        return


async def process_job(job: dict):
    """
    处理单个解密任务
    """
    task_id = job["task_id"]
    hex_data = job.get("encrypted_data", "")#原始16进制数据
    username = job.get("username", "unknown")
    drone_id = job.get("hashcode", "")
    server_idx = job.get("server_idx", 0)  # 目标服务器索引
    server_db_id = job.get("server_db_id")  # server_stats.id（热重载后可用于重新映射）
    start_time = datetime.now().isoformat()  # 使用本地时间

    # 设置任务为处理中状态
    if runtime.redis_client:
        await runtime.redis_client.set(
            f"task:{task_id}", 
            json.dumps({
                "status": "processing",
                "username": username,
                "start_time": start_time,
                "server_idx": server_idx  # 记录处理服务器
            }), 
            ex=settings.queue_wait_timeout
        )

    # 速率限制（每秒请求数）
    if runtime.b_rate_limiter:
        await runtime.b_rate_limiter.acquire()

    # 控制并发
    if runtime.b_concurrency_sema:
        await runtime.b_concurrency_sema.acquire()
    
    # 初始化变量（确保 finally 中可用）
    is_keygen_success = False
    KeySucc_Sn = ""
    try:
        # 获取目标服务器对象
        target_server = get_server(server_idx)
        if not target_server and server_db_id is not None:
            # 服务器列表重载后 idx 可能变化，尝试按 db_id 找回
            target_server = get_server_by_db_id(server_db_id)
            if target_server:
                server_idx = target_server.idx

        if not target_server:
            # 服务器可能已被停用(flag=0)并在重载后从内存列表移除
            raise RuntimeError("SERVER_MAINTENANCE")

        # 以实际 server 为准
        server_db_id = target_server.db_id

        #  更新数据库lastRequestTime
        # 从队列拿出密钥包，发往服务器之前更新最后请求时间
        try:
            async with AsyncSessionLocal() as db_session:
                result_update = await db_session.execute(
                    update(SysUser)
                    .where(SysUser.user_name == username)
                    .values(lastRequestTime=datetime.now())
                )
                await db_session.commit()
                # 检查是否更新成功（如果用户不存在，rowcount为0）
                if result_update.rowcount == 0:
                    print(f" 警告： {username} 不存在，无法更新lastRequestTime")
        except Exception as db_error:
            # 数据库更新失败不应该影响主业务流程，只记录日志
            print(f"更新lastRequestTime失败: {db_error}")

        # 调用目标服务器，获取原始响应
        BJ_TZ = timezone(timedelta(hours=8))
        now = datetime.now(BJ_TZ)
        time_str = now.strftime("%Y-%m-%d %H:%M:%S")
        retry_count = await add_key_to_cache(drone_id, server_idx)
        print(f"{time_str}:解密前： {username}的密钥({drone_id})第{retry_count}次发往对应的服务器 {server_idx}")

        result = await decrypt_with_retry(hex_data, target_server)#调用目标服务器解密数据，自动处理token失效重试
        # 把服务器的响应原样存入Redis，供客户端获取（保留开始时间+完成时间）
        if runtime.redis_client:
            await runtime.redis_client.set(
                f"task:{task_id}",
                json.dumps({
                    "status": "completed",
                    "data": result,
                    "username": username,
                    "start_time": start_time,
                    "finish_time": datetime.now().isoformat(),  # 使用本地时间
                    "server_idx": server_idx
                }),
                ex=settings.queue_wait_timeout,
            )
        # 情况1: 密钥包首次解密成功 - msg="keygen_succ"
        if isinstance(result, dict) and result.get("msg") == "keygen_succ":
            is_keygen_success = True
            KeySucc_Sn = result.get("sn", "")
            key_info = await find_key_in_cache(drone_id)
            retry_count = key_info.retry_count if key_info else 1
            print(f"{datetime.now(BJ_TZ).strftime('%Y-%m-%d %H:%M:%S')} ,({username})的密钥包解密成功 ，hashcode={drone_id},sn={KeySucc_Sn} ,服务器 {server_idx} keygen_succ======, 第{retry_count}次解密成功")
            try:
                async with AsyncSessionLocal() as db_session:
                    await db_session.execute(
                        update(SysUser).where(SysUser.user_name == username)
                        .values(remaining_requests=SysUser.remaining_requests+1)
                    )
                    await db_session.commit()
            except Exception as e:
                print(f"更新服务器最后请求时间失败: {e}")
            # 分离事务以减少锁竞争：更新ServerStats
            if server_db_id is None:
                print(f"服务器 {server_idx} 未绑定数据库ID，跳过 ServerStats 更新")
            else:
                try:
                    async with AsyncSessionLocal() as db_session:
                        await db_session.execute(
                            update(ServerStats).where(ServerStats.id == server_db_id)
                            .values(request_total=ServerStats.request_total + 1, key_success=ServerStats.key_success + 1,last_key_success_time=datetime.now())
                        )
                        await db_session.commit()
                except Exception as e:
                    print(f"Update ServerStats failed (keygen_succ): {e}")
            # 分离事务：更新SysUser和插入日志
            try:
                async with AsyncSessionLocal() as db_session:
                    # 查询 user_id
                    row = (await db_session.execute(
                        select(SysUser.user_id).where(SysUser.user_name == username)
                    )).fetchone()
                    if row:
                        user_id = row[0]
                        # 更新用户成功次数
                        await db_session.execute(
                            update(SysUser).where(SysUser.user_id == user_id)
                            .values(decrypt_success_count=SysUser.decrypt_success_count + 1)
                        )
                        # 插入解密日志和关联记录
                        if server_db_id is not None:
                            db_session.add(UserDecryptLog(user_id=user_id, server_id=server_db_id, decrypt_time=datetime.now()))
                            db_session.add(ServerKeyRelation(server_id=server_db_id, user_id=user_id, decrypt_time=datetime.now()))
                        else:
                            print(f"服务器 {server_idx} 未绑定数据库ID，跳过解密日志写入")
                        await db_session.commit()
            except Exception as e:
                print(f"Update User logs failed (keygen_succ): {e}")
#or result.get("msg") == "keygen_decrypting"
        elif isinstance(result, dict) and (result.get("msg") == "keygen_busy" ):
            if server_db_id is None:
                print(f"服务器 {server_idx} 未绑定数据库ID，跳过 ServerStats/繁忙日志更新")
            else:
                try:
                    async with AsyncSessionLocal() as db_session:
                        # 更新 ServerStats
                        await db_session.execute(
                            update(ServerStats).where(ServerStats.id == server_db_id)
                            .values(request_total=ServerStats.request_total + 1, keygen_busy=ServerStats.keygen_busy + 1)
                        )
                        # 插入繁忙日志
                        db_session.add(ServerKeygenBusyLog(server_id=server_db_id, busy_time=datetime.now()))
                        await db_session.commit()
                except Exception as e:
                    print(f"更新 ServerStats/Logs 失败 (keygen_busy): {e}")
            #需要将服务器标记为忙碌同时需要将密钥加入队列
            set_server_busy(server_idx)
            is_keygen_success = True
            print(f"{time_str}: {username}的密钥({drone_id})请求服务器 {server_idx} 导致变为忙碌")
        elif isinstance(result, dict) and result.get("msg")=="key_exist":
                key_exist_sn = result.get("sn", "")
                if key_exist_sn:
                    is_keygen_success = True
                    KeySucc_Sn = key_exist_sn
                    key_info = await find_key_in_cache(drone_id)
                    retry_count = key_info.retry_count if key_info else 1
                    if key_info and not key_info.sn:
                        print(f"{datetime.now(BJ_TZ).strftime('%Y-%m-%d %H:%M:%S')} ,({username})的密钥缓存补充SN成功，hashcode={drone_id},sn={key_exist_sn} ,服务器 {server_idx} keygen_succ======, 第{retry_count}次成功")
                        if server_db_id is not None:
                            try:
                                async with AsyncSessionLocal() as db_session:
                                    await db_session.execute(
                                        update(ServerStats).where(ServerStats.id == server_db_id)
                                        .values(last_key_success_time=datetime.now())
                                    )
                                    await db_session.commit()
                            except Exception as e:
                                print(f"Update ServerStats.last_key_success_time failed (key_exist): {e}")
                    else:
                        print(f"{time_str}: {username}的密钥({drone_id})已存在于服务器{server_idx}中,sn={key_exist_sn} key_exist, 第{retry_count}次解密成功")
        # 情况2: 其他情况不扣费
    except Exception as e:
        # 处理失败，记录错误信息和完成时间
        error_detail = str(e)
        print(f"Task {task_id} failed: {error_detail}")

        error_code = None
        if isinstance(e, RuntimeError) and error_detail == "SERVER_MAINTENANCE":
            error_code = "server_maintenance"
            error_msg = "Server is under maintenance, please wait!"
        else:
            error_msg = f"Task processing failed: {error_detail}"
        is_keygen_success = False  # 确保失败时不加入缓存
        KeySucc_Sn = ""
        if runtime.redis_client:
            await runtime.redis_client.set(
                f"task:{task_id}",
                json.dumps({
                    "status": "failed",
                    "error_code": error_code,
                    "error": error_msg,
                    "username": username,
                    "start_time": start_time,
                    "finish_time": datetime.now().isoformat()
                }),
                ex=settings.queue_wait_timeout,
            )
            
    finally:
        # 【关键】无论成功还是失败，都必须清理 _processing_keys
        # 否则 drone_id 会永久卡在处理中队列里，导致后续请求一直返回 key_gen_busy
        if drone_id:
            await on_keygen_result(
                hash_code=drone_id,
                server_idx=server_idx,
                success=is_keygen_success,
                sn=KeySucc_Sn
            )
        
        # 释放并发信号量
        if runtime.b_concurrency_sema:
            runtime.b_concurrency_sema.release()


async def decrypt_with_retry(hex_data: str, server: ServerInfo):
    """
    调用目标服务器解密数据
    
    Args:
        hex_data: 16进制数据
        server: 目标服务器信息对象（包含URL、账号、Token等）
    """
    # 使用缓存的URL，避免每次拼接
    if not hasattr(server, '_decrypt_url'):
        server._decrypt_url = f"{server.url}/api/yd/decryptl"
    decrypt_url = server._decrypt_url

    # 打印完整的请求信息（hex数据截取前20字符）
    #print(f"请求服务器 {server.idx}: URL={decrypt_url}, hex={hex_data[:40]}...")
    
    # 调用目标服务器，自动处理token失效重试
    response = await server_request_with_token_retry(
        server=server,
        url=decrypt_url,
        params={"hex": hex_data},
        timeout=30,
        max_retry=1
    )

    # 检查HTTP状态码
    #这里要说明一点，发往目的解密服务器中可能不存在对应的密钥：1要么就是重启过2要么就是服务器繁忙的时候，已经把该密钥加入缓存中了
    if response.status_code != 200:
        error_detail = f"服务器 {server.idx} 返回错误: HTTP {response.status_code}"
        print(f" {error_detail}")
        print(f"   响应内容: {response.text[:200]}")  # 只打印前200字符

    # 解析响应
    try:
        result = response.json()
        return result
    except Exception as e:
        print(f"服务器 {server.idx} 响应解析失败: {e}")
        raise Exception(f"服务器响应格式错误: {str(e)}")

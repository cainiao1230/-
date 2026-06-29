# 导入用于生成唯一任务ID的uuid库
import uuid
# 导入用于可逆解密的AES库
import base64
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad
# 导入用于异步操作的asyncio
import asyncio
import json
import time
import secrets
import hashlib
from typing import Optional
from datetime import datetime, timedelta
# 导入JWT库
import jwt
import random

from ..db import AsyncSessionLocal
from ..models import ServerStats, UserDecryptLog, SysUser # 确保已导入 ServerStats
# 导入FastAPI相关依赖
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.responses import Response
# 导入SQLAlchemy用于数据库操作的select
from sqlalchemy import select, update
# 导入异步数据库会话
from sqlalchemy.ext.asyncio import AsyncSession


# 导入自定义的数据库依赖、模型、数据结构和任务服务
from ..db import get_db
from ..models import SysUser
from ..schemas import SubmitResponse, QuickSubmitRequest, OptimizedSubmitResponse, LoginResponse
from ..task_service import push_task_to_queue
from ..config import settings
from ..packet_parser import parse_packet
from ..load_balancer import (
    handle_key_packet, 
    handle_data_packet,
    find_key_in_cache,
    init_servers,
    remove_from_processing,
    get_server
)
from ..worker import decrypt_with_retry, get_valid_token_for_server
from .. import runtime


# Token过期时间：48小时（秒）
TOKEN_EXPIRE_SECONDS = 48 * 60 * 60

# JWT密钥（用于签名token），从配置中加载
JWT_SECRET_KEY = settings.jwt_secret_key
JWT_ALGORITHM = "HS256"
JWT_ISSUER = "ApiStore"
JWT_AUDIENCE = "ApiStore"


def decrypt_password(ciphertext_b64: str) -> str | None:
    try:
        key = settings.aes_key.encode("utf-8")
        iv = settings.aes_iv.encode("utf-8")
        cipher = AES.new(key, AES.MODE_CBC, iv)
        plaintext = unpad(cipher.decrypt(base64.b64decode(ciphertext_b64)), AES.block_size)
        return plaintext.decode("utf-8")
    except Exception:
        return None


# 创建API路由器，前缀为/api，标签为tasks
router = APIRouter(prefix="/api", tags=["tasks"])




async def generate_user_token(username: str) -> str:
    """为用户生成JWT格式的token并存储到Redis
    
    生成固定长度355字符的JWT token，包含用户名、角色、过期时间等信息。
    Token绑定用户名，且每次生成都是唯一的。
    
    Args:
        username: 用户名
    
    Returns:
        生成的JWT token字符串（固定355字符）
    """
    # 计算过期时间
    exp_time = datetime.utcnow() + timedelta(seconds=TOKEN_EXPIRE_SECONDS)
    exp_timestamp = int(exp_time.timestamp())
    
    # 生成唯一标识（5字符，确保同一用户多次登录生成不同token）
    unique_id = hashlib.md5(f"{username}:{time.time()}:{secrets.token_hex(4)}".encode()).hexdigest()[:5]
    
    # 用户名填充到固定8字符（确保token长度固定为355字符）
    padded_username = username.ljust(8)[:8]
    
    # 构建JWT payload（模拟.NET风格的claims）
    payload = {
        "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name": padded_username,
        "http://schemas.microsoft.com/ws/2008/06/identity/claims/role": "0",
        "exp": exp_timestamp,
        "iss": JWT_ISSUER,
        "aud": JWT_AUDIENCE,
        "jti": unique_id,  # JWT ID，确保唯一性
    }
    
    # 生成JWT token（固定355字符）
    token = jwt.encode(payload, JWT_SECRET_KEY, algorithm=JWT_ALGORITHM)
    
    # 存储到Redis，key为 user_token:{token}，value为原始用户名
    if runtime.redis_client:
        await runtime.redis_client.setex(
            f"user_token:{token}",
            TOKEN_EXPIRE_SECONDS,
            username  # 存储原始用户名（不含填充）
        )
    
    return token


# 内存缓存：token -> (username, expire_time)，避免每次都查Redis
_token_cache: dict = {}


def _build_json_response(result) -> Response:
    """将解密结果以 text/plain 格式返回（带缩进，与截图一致）"""
    if isinstance(result, (dict, list)):
        content = json.dumps(result, indent=2, ensure_ascii=False)
    elif isinstance(result, str):
        # 尝试解析，确保是合法JSON
        try:
            parsed = json.loads(result)
            content = json.dumps(parsed, indent=2, ensure_ascii=False)
        except json.JSONDecodeError:
            content = result  # 原样返回
    else:
        content = json.dumps(result, indent=2, ensure_ascii=False)

    return Response(content=content, media_type="text/plain; charset=utf-8")


async def validate_token(token: str) -> Optional[str]:
    """验证token并返回对应的用户名（带内存缓存）"""
    # 1. 先查内存缓存
    cached = _token_cache.get(token)
    if cached:
        username, expire_ts = cached
        if time.time() < expire_ts:
            return username
        else:
            del _token_cache[token]  # 过期清理
    
    # 2. 缓存未命中，查Redis
    if not runtime.redis_client:
        return None
    
    username = await runtime.redis_client.get(f"user_token:{token}")
    if username:
        username = username.decode("utf-8") if isinstance(username, bytes) else username
        # 缓存到内存（30分钟有效，匹配用户缓存时长）
        _token_cache[token] = (username, time.time() + 1800)
        return username
    return None


async def get_user(username: str, db: AsyncSession = None) -> Optional[SysUser]:
    """获取用户信息（实时查询，不缓存配额）
    
    Args:
        username: 用户名
        db: 数据库会话（可选）
    
    Returns:
        用户对象或None
    """
    # 每次都查数据库，确保配额信息准确（数据库有连接池+索引，性能足够）
    if db is None:
        async with AsyncSessionLocal() as db:
            res = await db.execute(select(SysUser).where(SysUser.user_name == username))
            return res.scalar_one_or_none()
    else:
        res = await db.execute(select(SysUser).where(SysUser.user_name == username))
        return res.scalar_one_or_none()


async def get_user_orders(user: SysUser) -> list:
    """获取用户订单信息（请求次数）
    
    Args:
        user: 用户对象
    
    Returns:
        订单列表
    """
    # 构建订单信息：显示已使用次数/总次数
    if user.total_requests == -1:
        # 无限制
        order_detail = f"{user.remaining_requests}/unlimited"
    else:
        used = user.remaining_requests
        total = user.total_requests
        order_detail = f"{used}/{total}"
    
    return [f"{user.user_name}: {order_detail}"]


async def wait_for_task_result(task_id: str,username:str, max_wait: int = None,) -> dict:
    """等待任务完成并返回结果
    
    Args:
        task_id: 任务ID
        max_wait: 最大等待时间（秒），默认使用 settings.queue_wait_timeout
    
    Returns:
        包含status和decrypted_data的字典
    
    Raises:
        HTTPException: 任务失败或超时时抛出
    """
    if max_wait is None:
        max_wait = settings.queue_wait_timeout
    
    start_time = time.time()
    
    while True:
        # 检查是否超时
        elapsed = time.time() - start_time
        if elapsed >= max_wait:
            print(f"任务{task_id}等待超时{max_wait}s")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="队列等待超时",
            )
        
        # 从Redis获取任务状态
        if runtime.redis_client:
            result = await runtime.redis_client.get(f"task:{task_id}")
            
            # key 不存在 = 已超时自动过期，返回服务器繁忙
            if result is None:
                print(f"用户:{username}解密任务超时: {task_id}")
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Server busy, please retry later",
                )
            
            data = json.loads(result)# 解析任务结果JSON
            task_status = data.get("status")

            if task_status == "completed":
                return data
            
            # 任务处理失败
            if task_status == "failed":
                error_msg = data.get("error", "Task processing failed")
                error_code = data.get("error_code")
                # 打印完整错误到日志
                print(f" Task {task_id} failed: {error_msg}")
                # 停用/维护场景：返回可提示用户重试的 503
                if error_code == "server_maintenance":
                    raise HTTPException(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        detail=error_msg,
                    )

                # 默认：返回通用错误给客户端，隐藏服务器详情
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="Task processing failed",
                )
        # 等待一段时间后重试（间隔越短响应越快，但CPU开销越大）
        await asyncio.sleep(0.02)


#  登录接口
@router.get("/login", response_model=LoginResponse)
async def login(
    username: str = Query(..., description="用户名"),#从query参数获取用户名
    password: str = Query(..., description="密码"),#从query参数获取密码
    db: AsyncSession = Depends(get_db)
):
    """登录接口：验证用户名密码，返回token
    
    这一步只是为了获取token，每24小时只需要申请一次。
    
    访问示例：http://localhost:8765/api/task/login?username=用户名&password=密码
    
    Returns:
        成功: {"success": true, "msg": "", "data": {"token": "xxx", "orders": ["用户名: 已用次数/总次数"]}}
        失败: {"success": false, "msg": "错误信息", "data": null}
    """
    # 校验用户身份：根据用户名查找用户（去除首尾空格）
    username = username.strip() if username else ""
    res = await db.execute(select(SysUser).where(SysUser.user_name == username))
    user: SysUser | None = res.scalar_one_or_none()
    
    # 检查用户是否存在且状态正常
    if not user or user.status != "0":
        return LoginResponse(
            success=False,
            msg="User not found or account disabled",
            data=None
        )
    
    # 校验密码是否正确（AES/CBC/PKCS5 Base64）
    decrypted = decrypt_password(user.password)
    if not decrypted or decrypted != password:
        return LoginResponse(
            success=False,
            msg="Invalid password",
            data=None
        )
    
    # 生成token
    token = await generate_user_token(username)
    
    # 获取订单信息
    orders = await get_user_orders(user)
    
    return LoginResponse(
        success=True,
        msg="",
        data={
            "token": token,
            "orders": orders
        }
    )


#  解密接口（支持两种认证方式）
# 全局内存计数器：user_id -> 解密成功次数
user_decrypt_counter = {}

@router.get("/yd/decryptl")
async def quick_submit(
    hex: str = Query(..., description="16进制数据"),
    username: Optional[str] = Query(None, description="用户名（方式一）"),
    password: Optional[str] = Query(None, description="密码（方式一）"),
    token: Optional[str] = Query(None, description="登录token（方式二）")
):
    """解密接口：支持两种认证方式
    
    方式一：用户名 + 密码 + hex
        http://localhost:5000/api/yd/decryptl?username=xxx&password=xxx&hex=xxx
    
    方式二：token + hex（token从登录接口获取，24小时有效，性能更优）
        http://localhost:5000/api/yd/decryptl?token=xxx&hex=xxx
    """
    user: SysUser | None = None
    
    #  认证逻辑
    # 方式二：token认证（优先检查，token缓存避免查Redis）
    if token:
        validated_username = await validate_token(token)
        if not validated_username:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED, 
                detail="Invalid or expired token"
            )
        # 实时查询用户信息（确保配额准确，数据库连接池性能足够）
        user = await get_user(validated_username)
        if not user or user.status != "0":
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED, 
                detail="User not found or account disabled"
            )
    
    # 方式一：用户名+密码认证（需要数据库查询）
    elif username and password:
        # 获取数据库连接
        async with AsyncSessionLocal() as db:
            # 校验用户身份：根据用户名查找用户（去除首尾空格）
            username = username.strip()
            res = await db.execute(select(SysUser).where(SysUser.user_name == username))
            user = res.scalar_one_or_none()
            # 检查用户是否存在且状态正常
            if not user or user.status != "0":
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED, 
                    detail="User not found or account disabled"
                )
            # 校验密码是否正确（AES/CBC/PKCS5 Base64）
            decrypted = decrypt_password(user.password)
            if not decrypted or decrypted != password:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED, 
                    detail="Invalid password"
                )
    
    else:
        # 既没有token也没有username+password
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Authentication required: username+password or token"
        )
    
    #  解析数据包
    try:
        packet_info = parse_packet(hex)
        # 检查是否为有效数据包
        if not packet_info['is_valid']:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="useless packet"
            )
        
        # 提取包类型信息（解包只用于判断，发送给B服务器的是原始数据）
        raw_hex = packet_info['raw_bytes'].hex()  # 原始176字节（发给B服务器）
        packet_type = packet_info['packet_type']
        is_key_packet = packet_info['is_key_packet']
        drone_id = packet_info['drone_id']  # hash_code，8位hex字符串

        if is_key_packet:
            #  密钥包通过率控制
            if user.decrypt_percent < 100:
                rand_val = random.randint(1, 100)
                if rand_val > user.decrypt_percent:
                    return {
                        "msg": "keygen_busy",
                        "note": "waiting 36s and try again."
                    }
        
        #  请求次数检查（实时查询+同步扣费）
        # 重新查询数据库获取最新配额（管理员可能随时修改）
        fresh_user = await get_user(user.user_name)
        if fresh_user:
            user = fresh_user  # 使用最新的用户信息
        
        if user.total_requests is not None and user.total_requests != -1:
            # 预检：已用次数达到或超过总配额时拒绝
            if user.remaining_requests >= user.total_requests:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Request quota exceeded"
                )

        # 负载均衡处理
        server_idx = 0  # 默认服务器索引
        if is_key_packet:
            # 密钥包：检查是否已存在或正在处理
            lb_result = await handle_key_packet(drone_id)
            action = lb_result.get("action")
            
            if action == "key_exist" :
                    server_idx = lb_result.get("server_idx", 0)

            elif action == "key_decrypting":
                # 正在处理中
                print(f" 密钥正在处理队列中: drone_id={drone_id}")
                return {
                    "msg": "key_gen_busy",
                    "note": "The key package is in queue"
                }
            elif action == "all_servers_busy":
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="All servers busy, please retry later"
                )
            elif action == "dispatch":
                # 分发到指定服务器
                server_idx = lb_result.get("server_idx", 0)
        
        else:
            #  数据包：直接调用解密服务器，不走队列
            lb_result = await handle_data_packet(drone_id,username)
            action = lb_result.get("action")
            if action == "nokey":
                # 密钥不存在（快速返回，无日志）
                return {
                    "msg": "no_key"
                }
            elif action == "dispatch":
                # 直接发往密钥所在服务器，跳过队列（快速路径，无日志）
                server_idx = lb_result.get("server_idx", 0)
                try:
                    target_server = get_server(server_idx)
                    if not target_server:
                        raise Exception(f"服务器 {server_idx} 不存在")
                    server_db_id = target_server.db_id
                    # 《更新服务器请求总数 》
                    try:
                        async with AsyncSessionLocal() as update_db:
                            if server_db_id is None:
                                print(f"服务器 {server_idx} 未绑定数据库ID，跳过 request_total/解密日志更新")
                            else:
                                result_server_update = await update_db.execute(
                                    update(ServerStats)
                                    .where(ServerStats.id == server_db_id)
                                    .values(request_total=ServerStats.request_total + 1)
                                )
                                # 新增：插入用户解密日志
                                update_db.add(UserDecryptLog(user_id=user.user_id, server_id=server_db_id, decrypt_time=datetime.now()))
                                await update_db.commit()

                                if result_server_update.rowcount == 0:
                                    print(f"警告：服务器 db_id={server_db_id} 不存在，无法更新 request_total")
                    except Exception as server_db_error:
                        print(f"更新服务器 request_total 失败: {server_db_error}")
                    # 直接返回解密结果（零延迟，扣费已在前面统一处理）

                    result = await decrypt_with_retry(raw_hex, target_server)
                    lng = None
                    lat = None
                    if isinstance(result, dict):
                        lng = result.get("lon")
                        lat = result.get("lat")
                        async with AsyncSessionLocal() as update_db:
                            await update_db.execute(
                                update(SysUser)
                                .where(SysUser.user_id == user.user_id)
                                .values(
                                    remaining_requests=SysUser.remaining_requests+1,  # 已用次数+1
                                )
                            )
                            await update_db.commit()
                    # 维护计数器
                    if user and hasattr(user, 'user_id'):
                        uid = user.user_id
                        user_decrypt_counter[uid] = user_decrypt_counter.get(uid, 0) + 1
                        if user_decrypt_counter[uid] >= 10 and lng is not None and lat is not None:
                            async with AsyncSessionLocal() as update_db:
                                await update_db.execute(
                                    update(SysUser)
                                    .where(SysUser.user_id == uid)
                                    .values(
                                        last_request_lng=lng,
                                        last_request_lat=lat,
                                    )
                                )
                                await update_db.commit()
                            user_decrypt_counter[uid] = 0
                    return _build_json_response(result)
                except Exception as e:
                    print(f"数据包直接解密失败: {e}")
                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail="Task processing failed"
                    )
    except ValueError as e:
        # 数据包长度或格式错误
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid packet format: {str(e)}"
        )

    # 直接从SysUser表获取优先级和更新时间
    priority = user.priority if hasattr(user, 'priority') else 10
    update_time = user.update_time if hasattr(user, 'update_time') else None

    # 记录服务器 db_id，便于热重载后 worker 重新映射到正确服务器
    server_db_id = None
    try:
        target_server = get_server(server_idx)
        server_db_id = target_server.db_id if target_server else None
    except Exception:
        server_db_id = None
    # 生成唯一任务ID
    task_id = uuid.uuid4().hex
    # 推送密钥包到消息队列，附带优先级
    try:
        await push_task_to_queue(
            {
                "task_id": task_id,
                "username": user.user_name,
                "priority": priority,
                "update_time": str(update_time) if update_time else "",
                "encrypted_data": raw_hex,
                "packet_type": packet_type,
                "is_key_packet": is_key_packet,
                "hashcode": drone_id,
                "server_idx": server_idx,
                "server_db_id": server_db_id,
            },
            priority,
        )
    except Exception as e:
        # 入队失败，回滚负载均衡状态
        if is_key_packet and drone_id:
            await remove_from_processing(drone_id)
            print(f"任务入队失败，已回滚负载均衡状态: {drone_id}")
        raise

    # 注意：如果需要极致性能，可以直接返回task_id让客户端轮询
    # return {"task_id": task_id, "status": "processing"}
    
    try:
        result = await wait_for_task_result(task_id,username)
        b_server_response = result.get("data", {})
        response_data = {}
        
        if isinstance(b_server_response, dict):
            response_data.update(b_server_response)
        elif isinstance(b_server_response, str):
            try:
                parsed_data = json.loads(b_server_response)
                if isinstance(parsed_data, dict):
                    response_data.update(parsed_data)
                else:
                    response_data["data"] = parsed_data
            except json.JSONDecodeError:
                response_data["data"] = b_server_response
        else:
            response_data["data"] = b_server_response
        
        return _build_json_response(response_data)
    except HTTPException:
        raise

import asyncio
import json
import uuid
import websockets
import os
import base64
import time
import logging
from pathlib import Path
from datetime import datetime
import sys
import threading
import http.server
import socketserver
# import webbrowser

# ========== 统一数据目录（基于可执行文件所在目录） ==========
if getattr(sys, 'frozen', False):
    # 打包为 exe 时，使用 exe 所在目录
    BASE_DIR = Path(sys.executable).parent / "Main_program_file"
else:
    # 开发环境使用当前目录
    BASE_DIR = Path("./Main_program_file")

BASE_DIR.mkdir(exist_ok=True)          # 确保主目录存在

# ========== 日志配置 ==========
LOG_FILE = BASE_DIR / "server.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(str(LOG_FILE), encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ========== 管理员密码持久化 ==========
PASSWORD_FILE = BASE_DIR / "admin_pass.txt"

def load_admin_password():
    if PASSWORD_FILE.exists():
        with open(PASSWORD_FILE, 'r') as f:
            return f.read().strip()
    else:
        default = "admin123"
        with open(PASSWORD_FILE, 'w') as f:
            f.write(default)
        return default

def save_admin_password(pwd):
    with open(PASSWORD_FILE, 'w') as f:
        f.write(pwd)

ADMIN_PASSWORD = load_admin_password()

# ========== 全局状态 ==========
connected = set()
nicknames = {}
rooms = {}
user_room = {}
client_info = {}
is_admin = {}
muted_users = {}  # nickname -> expiry_timestamp (None 表示永久)

uploading_files = {}
downloading_files = {}

UPLOAD_DIR = BASE_DIR / "wj"
UPLOAD_DIR.mkdir(exist_ok=True)          # 确保文件上传目录存在
file_metadata = {}

# ========== 工具函数 ==========
def get_lobby_users():
    return [ws for ws in connected if user_room.get(ws) is None and ws in nicknames]

def get_room_members(room_id):
    if room_id in rooms:
        return list(rooms[room_id]['members'])
    return []

def get_rooms_info_for_user():
    result = []
    for rid, room in rooms.items():
        if not room['is_private']:
            result.append({
                'room_id': rid,
                'name': room['name'],
                'user_count': len(room['members']),
                'has_password': room['password'] is not None,
                'is_private': False,
                'owner': nicknames.get(room['owner'], '未知')
            })
    return result

def get_user_list_for_ws(ws):
    if ws not in nicknames:
        return []
    room_id = user_room.get(ws)
    if room_id is None:
        return [nicknames[w] for w in get_lobby_users()]
    else:
        return [nicknames[w] for w in get_room_members(room_id)]

def get_file_list(room_id=None):
    """获取文件列表，若目录不存在则创建空列表"""
    if not UPLOAD_DIR.exists():
        UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
        return []
    files = []
    for f in UPLOAD_DIR.iterdir():
        if f.is_file():
            meta = file_metadata.get(f.name)
            if meta is None:
                continue
            if meta['room_id'] == room_id:
                stat = f.stat()
                files.append({
                    'name': f.name,
                    'size': stat.st_size,
                    'modified': stat.st_mtime,
                    'uploader': meta['uploader'],
                    'room_id': meta['room_id']
                })
    return files

async def broadcast_file_list(room_id=None):
    files = get_file_list(room_id)
    msg = json.dumps({'type': 'file_list', 'files': files})
    if room_id is None:
        targets = get_lobby_users()
    else:
        targets = get_room_members(room_id)
    for ws in targets:
        if ws in nicknames:
            try:
                await ws.send(msg)
            except:
                pass

async def send_file_list_to_user(ws, room_id=None):
    files = get_file_list(room_id)
    await ws.send(json.dumps({'type': 'file_list', 'files': files}))

# ========== 广播函数 ==========
async def broadcast_to_room(room_id, message):
    for ws in get_room_members(room_id):
        try:
            await ws.send(message)
        except:
            pass

async def broadcast_to_lobby(message):
    for ws in get_lobby_users():
        try:
            await ws.send(message)
        except:
            pass

async def broadcast_room_list_to_lobby():
    rooms_info = get_rooms_info_for_user()
    msg = json.dumps({'type': 'room_list', 'rooms': rooms_info})
    for ws in connected:
        if ws in nicknames and not is_admin.get(ws, False):
            try:
                await ws.send(msg)
            except:
                pass

async def send_user_list(ws):
    users = get_user_list_for_ws(ws)
    await ws.send(json.dumps({
        'type': 'user_list',
        'users': users,
        'room_id': user_room.get(ws)
    }))

async def update_lobby_users_and_rooms():
    lobby_users = [nicknames[w] for w in get_lobby_users()]
    user_list_msg = json.dumps({'type': 'user_list', 'users': lobby_users, 'room_id': None})
    await broadcast_to_lobby(user_list_msg)
    await broadcast_room_list_to_lobby()
    for room_id, room in rooms.items():
        members = [nicknames[w] for w in room['members']]
        msg = json.dumps({'type': 'user_list', 'users': members, 'room_id': room_id})
        await broadcast_to_room(room_id, msg)

# ========== 房间操作辅助 ==========
async def leave_current_room(websocket, is_disconnect=False):
    room_id = user_room.get(websocket)
    if room_id is None:
        return
    room = rooms.get(room_id)
    if room:
        room['members'].discard(websocket)
        if not is_disconnect and nicknames.get(websocket):
            leave_msg = json.dumps({
                'type': 'system',
                'content': f"{nicknames[websocket]} 离开了房间"
            })
            await broadcast_to_room(room_id, leave_msg)
        if not room['members']:
            del rooms[room_id]
        else:
            members = [nicknames[w] for w in room['members']]
            msg = json.dumps({'type': 'user_list', 'users': members, 'room_id': room_id})
            await broadcast_to_room(room_id, msg)
    user_room[websocket] = None
    if websocket in client_info:
        client_info[websocket]['room'] = None

async def remove_user_from_room(websocket, target_ws, room_id, reason="被踢出"):
    room = rooms.get(room_id)
    if not room or target_ws not in room['members']:
        return False
    room['members'].discard(target_ws)
    user_room[target_ws] = None
    if target_ws in client_info:
        client_info[target_ws]['room'] = None
    await target_ws.send(json.dumps({
        'type': 'system',
        'content': f"你已被 {nicknames.get(websocket, '系统')} {reason} 出房间"
    }))
    await broadcast_to_room(room_id, json.dumps({
        'type': 'system',
        'content': f"{nicknames.get(target_ws, '用户')} 被 {nicknames.get(websocket, '系统')} {reason} 出房间"
    }))
    members = [nicknames[w] for w in room['members']]
    msg = json.dumps({'type': 'user_list', 'users': members, 'room_id': room_id})
    await broadcast_to_room(room_id, msg)
    await update_lobby_users_and_rooms()
    return True

# ========== 文件删除 ==========
async def delete_file(websocket, filename):
    meta = file_metadata.get(filename)
    if not meta:
        await websocket.send(json.dumps({'type': 'error', 'message': '文件不存在'}))
        return False
    uploader = meta['uploader']
    if nicknames.get(websocket) != uploader:
        await websocket.send(json.dumps({'type': 'error', 'message': '只有上传者可以删除文件'}))
        return False
    file_path = UPLOAD_DIR / filename
    try:
        if file_path.exists():
            file_path.unlink()
    except Exception as e:
        logger.error(f"删除文件失败 {filename}: {e}")
        await websocket.send(json.dumps({'type': 'error', 'message': f'删除文件失败: {e}'}))
        return False
    del file_metadata[filename]
    room_id = meta['room_id']
    await broadcast_file_list(room_id)
    sys_msg = json.dumps({
        'type': 'system',
        'content': f"🗑️ {uploader} 删除了文件：{filename}"
    })
    if room_id is None:
        await broadcast_to_lobby(sys_msg)
    else:
        await broadcast_to_room(room_id, sys_msg)
    logger.info(f"用户 {uploader} 删除了文件 {filename} (上下文: {'大厅' if room_id is None else f'房间{room_id}'})")
    return True

# ========== 管理员功能 ==========
async def admin_broadcast(admin_ws, data):
    target = data.get('target', 'all')
    content = data.get('message', '')
    if not content:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '消息内容不能为空'}))
        return
    msg = json.dumps({'type': 'system', 'content': f'[管理员广播] {content}'})
    if target == 'all':
        for ws in list(connected):
            if ws != admin_ws and not is_admin.get(ws, False):
                try:
                    await ws.send(msg)
                except:
                    pass
    elif target == 'lobby':
        await broadcast_to_lobby(msg)
    else:
        await broadcast_to_room(target, msg)
    await admin_ws.send(json.dumps({'type': 'admin_broadcast_ok', 'target': target, 'message': content}))

async def admin_kick_user(admin_ws, nickname):
    target_ws = None
    for ws, nick in nicknames.items():
        if nick == nickname:
            target_ws = ws
            break
    if not target_ws or target_ws == admin_ws:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {nickname} 不存在或不能踢出管理员'}))
        return
    await target_ws.send(json.dumps({'type': 'system', 'content': '你已被管理员踢出'}))
    await target_ws.close(1000, '被管理员踢出')
    await admin_ws.send(json.dumps({'type': 'admin_kick_ok', 'nickname': nickname}))

async def admin_move_user(admin_ws, nickname, target_room_id):
    target_ws = None
    for ws, nick in nicknames.items():
        if nick == nickname:
            target_ws = ws
            break
    if not target_ws or target_ws == admin_ws:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {nickname} 不存在或不能移动管理员'}))
        return
    if not target_room_id:
        target_room_id = None
    if target_room_id is not None and target_room_id not in rooms:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'房间 {target_room_id} 不存在'}))
        return
    await leave_current_room(target_ws, is_disconnect=False)
    if target_room_id is None:
        user_room[target_ws] = None
        if target_ws in client_info:
            client_info[target_ws]['room'] = None
        await target_ws.send(json.dumps({'type': 'system', 'content': f'管理员将你移到了大厅'}))
        await target_ws.send(json.dumps({'type': 'room_left', 'content': '你已被管理员移到大堂'}))
        await update_lobby_users_and_rooms()
        await send_user_list(target_ws)
        await send_file_list_to_user(target_ws, None)
    else:
        room = rooms[target_room_id]
        if nicknames[target_ws] in room['blacklist']:
            await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '用户在该房间黑名单中，无法移入'}))
            return
        room['members'].add(target_ws)
        user_room[target_ws] = target_room_id
        if target_ws in client_info:
            client_info[target_ws]['room'] = target_room_id
        await target_ws.send(json.dumps({
            'type': 'room_joined',
            'room_id': target_room_id,
            'room_name': room['name'],
            'is_private': room['is_private']
        }))
        join_msg = json.dumps({
            'type': 'system',
            'content': f"{nicknames[target_ws]} 被管理员移入了房间"
        })
        await broadcast_to_room(target_room_id, join_msg)
        for ws in room['members']:
            await send_user_list(ws)
        await update_lobby_users_and_rooms()
        await send_file_list_to_user(target_ws, target_room_id)
    await admin_ws.send(json.dumps({'type': 'admin_move_ok', 'nickname': nickname, 'room': target_room_id or '大厅'}))

async def admin_private_message(admin_ws, data):
    target_nick = data.get('target')
    content = data.get('content')
    if not target_nick or not content:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '缺少目标或内容'}))
        return
    target_ws = None
    for ws, nick in nicknames.items():
        if nick == target_nick:
            target_ws = ws
            break
    if not target_ws:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {target_nick} 不在线'}))
        return
    msg = json.dumps({'type': 'private_message', 'from': '管理员', 'content': content})
    await target_ws.send(msg)
    await admin_ws.send(json.dumps({'type': 'admin_private_ok', 'target': target_nick}))

async def admin_mute_user(admin_ws, data):
    target_nick = data.get('nickname')
    duration = data.get('duration', 0)
    if not target_nick:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '缺少昵称'}))
        return
    if target_nick not in nicknames.values():
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {target_nick} 不存在'}))
        return
    if duration == 0:
        muted_users[target_nick] = None
        msg = f'用户 {target_nick} 已被永久禁言'
    else:
        expiry = time.time() + duration * 60
        muted_users[target_nick] = expiry
        msg = f'用户 {target_nick} 已被禁言 {duration} 分钟'
    target_ws = next((ws for ws, nick in nicknames.items() if nick == target_nick), None)
    if target_ws:
        await target_ws.send(json.dumps({'type': 'system', 'content': f'你已被管理员禁言{"永久" if duration==0 else f" {duration} 分钟"}'}))
    await admin_ws.send(json.dumps({'type': 'admin_mute_ok', 'message': msg}))

async def admin_unmute_user(admin_ws, nickname):
    if not nickname:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '缺少昵称'}))
        return
    if nickname in muted_users:
        del muted_users[nickname]
        target_ws = next((ws for ws, nick in nicknames.items() if nick == nickname), None)
        if target_ws:
            await target_ws.send(json.dumps({'type': 'system', 'content': '你的禁言已被解除'}))
        await admin_ws.send(json.dumps({'type': 'admin_unmute_ok', 'message': f'已解除 {nickname} 的禁言'}))
    else:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {nickname} 未被禁言'}))

async def admin_get_files(admin_ws):
    files = []
    for f in UPLOAD_DIR.iterdir():
        if f.is_file():
            meta = file_metadata.get(f.name)
            if meta:
                stat = f.stat()
                files.append({
                    'name': f.name,
                    'size': stat.st_size,
                    'uploader': meta['uploader'],
                    'room_id': meta['room_id'] or '大厅',
                    'upload_time': datetime.fromtimestamp(meta['upload_time']).strftime('%Y-%m-%d %H:%M:%S')
                })
    await admin_ws.send(json.dumps({'type': 'admin_files', 'files': files}))

async def admin_delete_file(admin_ws, filename):
    if not filename:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '缺少文件名'}))
        return
    file_path = UPLOAD_DIR / filename
    if not file_path.exists():
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '文件不存在'}))
        return
    try:
        file_path.unlink()
        if filename in file_metadata:
            del file_metadata[filename]
        await admin_ws.send(json.dumps({'type': 'admin_delete_ok', 'filename': filename}))
        sys_msg = json.dumps({'type': 'system', 'content': f'管理员删除了文件：{filename}'})
        for ws in list(connected):
            if ws in nicknames and not is_admin.get(ws, False):
                try:
                    await ws.send(sys_msg)
                except:
                    pass
        for ws in list(connected):
            if ws in nicknames and not is_admin.get(ws, False):
                room_id = user_room.get(ws)
                await send_file_list_to_user(ws, room_id)
        logger.info(f"管理员删除了文件 {filename}")
    except Exception as e:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'删除失败: {e}'}))

async def admin_rename_user(admin_ws, data):
    old_nick = data.get('old_nickname')
    new_nick = data.get('new_nickname')
    if not old_nick or not new_nick:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '缺少昵称'}))
        return
    if new_nick in nicknames.values():
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'昵称 {new_nick} 已被占用'}))
        return
    target_ws = None
    for ws, nick in nicknames.items():
        if nick == old_nick:
            target_ws = ws
            break
    if not target_ws:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': f'用户 {old_nick} 不存在'}))
        return
    nicknames[target_ws] = new_nick
    if target_ws in client_info:
        client_info[target_ws]['nickname'] = new_nick
    if old_nick in muted_users:
        muted_users[new_nick] = muted_users.pop(old_nick)
    await target_ws.send(json.dumps({'type': 'system', 'content': f'管理员已将你的昵称更改为 {new_nick}'}))
    await update_lobby_users_and_rooms()
    await admin_ws.send(json.dumps({'type': 'admin_rename_ok', 'old': old_nick, 'new': new_nick}))

async def admin_change_password(admin_ws, data):
    global ADMIN_PASSWORD
    current = data.get('current_password')
    new = data.get('new_password')
    if not current or not new:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '请提供当前密码和新密码'}))
        return
    if current != ADMIN_PASSWORD:
        await admin_ws.send(json.dumps({'type': 'admin_error', 'message': '当前密码错误'}))
        return
    ADMIN_PASSWORD = new
    save_admin_password(new)
    await admin_ws.send(json.dumps({'type': 'admin_password_changed', 'message': '密码修改成功，请重新登录'}))

# ========== HTTP 服务器（用于提供静态页面） ==========
def start_http_server(port=8080, directory=None):
    if directory is None:
        if getattr(sys, 'frozen', False):
            directory = sys._MEIPASS
        else:
            directory = os.getcwd()
    os.chdir(directory)
    handler = http.server.SimpleHTTPRequestHandler
    with socketserver.TCPServer(("0.0.0.0", port), handler) as httpd:
        logger.info(f"✅ HTTP 服务器已启动，访问 http://localhost:{port}")
        httpd.serve_forever()

# ========== 主处理 ==========
async def handler(websocket):
    connected.add(websocket)
    client_ip = websocket.remote_address[0] if websocket.remote_address else 'unknown'
    client_info[websocket] = {'ip': client_ip, 'nickname': None, 'room': None}
    is_admin[websocket] = False
    logger.info(f"新连接: {websocket.remote_address} (IP: {client_ip})")
    try:
        async for raw_message in websocket:
            try:
                data = json.loads(raw_message)
            except:
                continue
            msg_type = data.get('type')

            # --- 管理员登录 ---
            if msg_type == 'admin_login':
                password = data.get('password', '')
                if password == ADMIN_PASSWORD:
                    is_admin[websocket] = True
                    await websocket.send(json.dumps({'type': 'admin_login_ok'}))
                    logger.info(f"管理员登录成功 (IP: {client_ip})")
                else:
                    await websocket.send(json.dumps({'type': 'admin_login_fail', 'message': '密码错误'}))
                    await websocket.close(1008, '密码错误')
                continue

            # --- 管理功能（仅管理员） ---
            if is_admin.get(websocket, False):
                if msg_type == 'admin_get_users':
                    users = []
                    for ws, info in client_info.items():
                        if ws in nicknames:
                            users.append({
                                'nickname': nicknames[ws],
                                'ip': info['ip'],
                                'room': info['room'] or '大厅',
                                'is_admin': is_admin.get(ws, False),
                                'is_muted': nicknames[ws] in muted_users
                            })
                    await websocket.send(json.dumps({'type': 'admin_users', 'users': users}))
                    continue

                elif msg_type == 'admin_get_rooms':
                    room_list = []
                    for rid, room in rooms.items():
                        room_list.append({
                            'room_id': rid,
                            'name': room['name'],
                            'owner': nicknames.get(room['owner'], '未知'),
                            'user_count': len(room['members']),
                            'is_private': room['is_private'],
                            'has_password': room['password'] is not None
                        })
                    await websocket.send(json.dumps({'type': 'admin_rooms', 'rooms': room_list}))
                    continue

                elif msg_type == 'admin_broadcast':
                    await admin_broadcast(websocket, data)
                    continue

                elif msg_type == 'admin_kick':
                    nickname = data.get('nickname')
                    if not nickname:
                        await websocket.send(json.dumps({'type': 'admin_error', 'message': '缺少昵称'}))
                    else:
                        await admin_kick_user(websocket, nickname)
                    continue

                elif msg_type == 'admin_move':
                    nickname = data.get('nickname')
                    target_room = data.get('room', '').strip() or None
                    if not nickname:
                        await websocket.send(json.dumps({'type': 'admin_error', 'message': '缺少昵称'}))
                    else:
                        await admin_move_user(websocket, nickname, target_room)
                    continue

                elif msg_type == 'admin_private_message':
                    await admin_private_message(websocket, data)
                    continue

                elif msg_type == 'admin_mute':
                    await admin_mute_user(websocket, data)
                    continue

                elif msg_type == 'admin_unmute':
                    await admin_unmute_user(websocket, data.get('nickname'))
                    continue

                elif msg_type == 'admin_get_files':
                    await admin_get_files(websocket)
                    continue

                elif msg_type == 'admin_delete_file':
                    await admin_delete_file(websocket, data.get('filename'))
                    continue

                elif msg_type == 'admin_rename':
                    await admin_rename_user(websocket, data)
                    continue

                elif msg_type == 'admin_change_password':
                    await admin_change_password(websocket, data)
                    continue

            # --- 普通用户消息 ---
            # 禁言检查（仅对普通用户）
            if not is_admin.get(websocket, False):
                sender_nick = nicknames.get(websocket)
                if sender_nick and sender_nick in muted_users:
                    expiry = muted_users[sender_nick]
                    if expiry is not None and expiry < time.time():
                        del muted_users[sender_nick]
                    else:
                        if msg_type in ['message', 'private_message']:
                            await websocket.send(json.dumps({'type': 'error', 'message': '你当前被禁言，无法发送消息'}))
                            continue

            # 设置昵称
            if msg_type == 'set_nickname':
                nickname = data['nickname'].strip()
                if not nickname:
                    await websocket.send(json.dumps({
                        'type': 'error', 'code': 'invalid_nickname',
                        'message': '昵称不能为空'
                    }))
                    continue
                if nickname in nicknames.values():
                    await websocket.send(json.dumps({
                        'type': 'error', 'code': 'nickname_taken',
                        'message': f'昵称 “{nickname}” 已被占用，请换个昵称'
                    }))
                    continue
                nicknames[websocket] = nickname
                user_room[websocket] = None
                client_info[websocket]['nickname'] = nickname
                client_info[websocket]['room'] = None
                await websocket.send(json.dumps({
                    'type': 'system', 'content': f'欢迎 {nickname}，你已进入大厅'
                }))
                logger.info(f"用户 {nickname} 已连接")
                await update_lobby_users_and_rooms()
                await send_user_list(websocket)
                await send_file_list_to_user(websocket, None)

            # --- 创建房间 ---
            elif msg_type == 'create_room':
                if websocket not in nicknames:
                    continue
                name = data['room_name'].strip()
                is_private = data.get('is_private', False)
                password = data.get('password', None)
                if password == '':
                    password = None
                room_id = str(uuid.uuid4())[:8]
                rooms[room_id] = {
                    'name': name,
                    'owner': websocket,
                    'is_private': is_private,
                    'password': password,
                    'members': {websocket},
                    'blacklist': set()
                }
                user_room[websocket] = room_id
                client_info[websocket]['room'] = room_id
                await websocket.send(json.dumps({
                    'type': 'room_joined',
                    'room_id': room_id,
                    'room_name': name,
                    'is_private': is_private
                }))
                await send_user_list(websocket)
                await update_lobby_users_and_rooms()
                await websocket.send(json.dumps({
                    'type': 'system',
                    'content': f'房间 "{name}" 创建成功，你已自动进入房间'
                }))
                await send_file_list_to_user(websocket, room_id)
                logger.info(f"用户 {nicknames[websocket]} 创建房间 {name} ({room_id})")

            # --- 加入公开房间 ---
            elif msg_type == 'join_room':
                room_id = data['room_id']
                password_attempt = data.get('password', '')
                if room_id not in rooms:
                    await websocket.send(json.dumps({'type': 'error', 'message': '房间不存在'}))
                    continue
                room = rooms[room_id]
                if room['is_private']:
                    await websocket.send(json.dumps({'type': 'error', 'message': '私密房间只能通过邀请加入'}))
                    continue
                if room['password'] and room['password'] != password_attempt:
                    await websocket.send(json.dumps({'type': 'error', 'message': '密码错误'}))
                    continue
                if nicknames[websocket] in room['blacklist']:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你已被该房间拉黑，无法加入'}))
                    continue
                await leave_current_room(websocket)
                room['members'].add(websocket)
                user_room[websocket] = room_id
                client_info[websocket]['room'] = room_id
                await websocket.send(json.dumps({
                    'type': 'room_joined',
                    'room_id': room_id,
                    'room_name': room['name'],
                    'is_private': False
                }))
                join_msg = json.dumps({
                    'type': 'system',
                    'content': f"{nicknames[websocket]} 加入了房间"
                })
                await broadcast_to_room(room_id, join_msg)
                for ws in room['members']:
                    await send_user_list(ws)
                await update_lobby_users_and_rooms()
                await send_file_list_to_user(websocket, room_id)
                logger.info(f"用户 {nicknames[websocket]} 加入房间 {room['name']} ({room_id})")

            # --- 邀请用户 ---
            elif msg_type == 'invite_user':
                target_nickname = data['target_nickname'].strip()
                if websocket not in nicknames or user_room.get(websocket) is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room_id = user_room[websocket]
                target_ws = None
                for ws, nick in nicknames.items():
                    if nick == target_nickname:
                        target_ws = ws
                        break
                if target_ws is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '用户不存在或不在线'}))
                    continue
                if target_ws == websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '不能邀请自己'}))
                    continue
                invite_msg = json.dumps({
                    'type': 'invitation',
                    'from': nicknames[websocket],
                    'room_id': room_id,
                    'room_name': rooms[room_id]['name'],
                    'is_private': rooms[room_id]['is_private']
                })
                await target_ws.send(invite_msg)
                await websocket.send(json.dumps({
                    'type': 'system',
                    'content': f'你已向 {target_nickname} 发送邀请'
                }))
                logger.info(f"用户 {nicknames[websocket]} 邀请 {target_nickname} 进入房间 {room_id}")

            # --- 接受邀请 ---
            elif msg_type == 'accept_invitation':
                room_id = data['room_id']
                if room_id not in rooms:
                    await websocket.send(json.dumps({'type': 'error', 'message': '房间已不存在'}))
                    continue
                room = rooms[room_id]
                if nicknames[websocket] in room['blacklist']:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你已被该房间拉黑，无法加入'}))
                    continue
                await leave_current_room(websocket)
                room['members'].add(websocket)
                user_room[websocket] = room_id
                client_info[websocket]['room'] = room_id
                await websocket.send(json.dumps({
                    'type': 'room_joined',
                    'room_id': room_id,
                    'room_name': room['name'],
                    'is_private': room['is_private']
                }))
                join_msg = json.dumps({
                    'type': 'system',
                    'content': f"{nicknames[websocket]} 通过邀请加入了房间"
                })
                await broadcast_to_room(room_id, join_msg)
                for ws in room['members']:
                    await send_user_list(ws)
                await update_lobby_users_and_rooms()
                await send_file_list_to_user(websocket, room_id)
                logger.info(f"用户 {nicknames[websocket]} 通过邀请加入房间 {room_id}")

            # --- 离开房间 ---
            elif msg_type == 'leave_room':
                await leave_current_room(websocket)
                await websocket.send(json.dumps({
                    'type': 'room_left',
                    'content': '你已返回大厅'
                }))
                await update_lobby_users_and_rooms()
                await send_user_list(websocket)
                await send_file_list_to_user(websocket, None)
                logger.info(f"用户 {nicknames[websocket]} 离开房间返回大厅")

            # --- 私聊消息 ---
            elif msg_type == 'private_message':
                target_nick = data.get('target')
                content = data.get('content')
                sender_nick = nicknames.get(websocket, '未知')
                if not target_nick:
                    await websocket.send(json.dumps({'type': 'error', 'message': '未指定私聊目标'}))
                    continue
                target_ws = None
                for ws, nick in nicknames.items():
                    if nick == target_nick:
                        target_ws = ws
                        break
                if target_ws is None or target_ws not in connected:
                    await websocket.send(json.dumps({'type': 'error', 'message': '目标用户不在线'}))
                    continue
                msg = json.dumps({
                    'type': 'private_message',
                    'from': sender_nick,
                    'content': content
                })
                await target_ws.send(msg)
                await websocket.send(json.dumps({
                    'type': 'private_message',
                    'from': sender_nick,
                    'content': content,
                    'is_self': True
                }))
                logger.info(f"私聊 {sender_nick} -> {target_nick}")

            # --- 聊天消息（大厅或房间） ---
            elif msg_type == 'message':
                sender_nick = nicknames.get(websocket, '未知')
                msg = json.dumps({
                    'type': 'message',
                    'nickname': sender_nick,
                    'content': data['content']
                })
                room_id = user_room.get(websocket)
                if room_id is None:
                    await broadcast_to_lobby(msg)
                    logger.info(f"大厅消息 {sender_nick}: {data['content'][:30]}...")
                else:
                    await broadcast_to_room(room_id, msg)
                    logger.info(f"房间 {room_id} 消息 {sender_nick}: {data['content'][:30]}...")

            # --- 创建者踢出成员 ---
            elif msg_type == 'kick_member':
                room_id = user_room.get(websocket)
                if room_id is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room = rooms.get(room_id)
                if not room or room['owner'] != websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '只有房主可以踢人'}))
                    continue
                target_nick = data.get('target_nickname')
                target_ws = None
                for ws, nick in nicknames.items():
                    if nick == target_nick:
                        target_ws = ws
                        break
                if target_ws is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '用户不存在'}))
                    continue
                if target_ws == websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '不能踢出自己'}))
                    continue
                await remove_user_from_room(websocket, target_ws, room_id, "被房主踢出")
                logger.info(f"用户 {nicknames[websocket]} 踢出 {target_nick}")

            # --- 房主删除房间 ---
            elif msg_type == 'delete_room':
                room_id = user_room.get(websocket)
                if room_id is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room = rooms.get(room_id)
                if not room or room['owner'] != websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '只有房主可以删除房间'}))
                    continue
                del rooms[room_id]
                for ws in list(room['members']):
                    user_room[ws] = None
                    if ws in client_info:
                        client_info[ws]['room'] = None
                    await ws.send(json.dumps({
                        'type': 'system',
                        'content': f'房间 "{room["name"]}" 已被房主删除，你已返回大厅'
                    }))
                    await send_user_list(ws)
                    await send_file_list_to_user(ws, None)
                await update_lobby_users_and_rooms()
                logger.info(f"房间 {room_id} 被房主 {nicknames[websocket]} 删除")

            # --- 添加黑名单 ---
            elif msg_type == 'add_blacklist':
                room_id = user_room.get(websocket)
                if room_id is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room = rooms.get(room_id)
                if not room or room['owner'] != websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '只有房主可以管理黑名单'}))
                    continue
                target_nick = data.get('target_nickname')
                if not target_nick:
                    await websocket.send(json.dumps({'type': 'error', 'message': '请指定用户昵称'}))
                    continue
                if target_nick == nicknames[websocket]:
                    await websocket.send(json.dumps({'type': 'error', 'message': '不能拉黑自己'}))
                    continue
                room['blacklist'].add(target_nick)
                await websocket.send(json.dumps({
                    'type': 'system',
                    'content': f'已将 {target_nick} 加入黑名单'
                }))
                target_ws = None
                for ws, nick in nicknames.items():
                    if nick == target_nick:
                        target_ws = ws
                        break
                if target_ws and target_ws in room['members']:
                    await remove_user_from_room(websocket, target_ws, room_id, "被加入黑名单")
                logger.info(f"用户 {nicknames[websocket]} 将 {target_nick} 加入黑名单")

            # --- 移除黑名单 ---
            elif msg_type == 'remove_blacklist':
                room_id = user_room.get(websocket)
                if room_id is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room = rooms.get(room_id)
                if not room or room['owner'] != websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '只有房主可以管理黑名单'}))
                    continue
                target_nick = data.get('target_nickname')
                if target_nick in room['blacklist']:
                    room['blacklist'].remove(target_nick)
                    await websocket.send(json.dumps({
                        'type': 'system',
                        'content': f'已将 {target_nick} 移出黑名单'
                    }))
                    logger.info(f"用户 {nicknames[websocket]} 将 {target_nick} 移出黑名单")
                else:
                    await websocket.send(json.dumps({
                        'type': 'error',
                        'message': '该用户不在黑名单中'
                    }))

            # --- 获取黑名单列表 ---
            elif msg_type == 'get_blacklist':
                room_id = user_room.get(websocket)
                if room_id is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '你不在房间中'}))
                    continue
                room = rooms.get(room_id)
                if not room or room['owner'] != websocket:
                    await websocket.send(json.dumps({'type': 'error', 'message': '只有房主可以查看黑名单'}))
                    continue
                blacklist = list(room['blacklist'])
                await websocket.send(json.dumps({'type': 'blacklist', 'users': blacklist}))

            # --- 文件上传相关 ---
            elif msg_type == 'upload_file_request':
                filename = data.get('filename')
                file_size = data.get('file_size')
                total_chunks = data.get('total_chunks')
                if not filename or file_size is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '缺少文件信息'}))
                    continue
                safe_name = os.path.basename(filename)
                file_path = UPLOAD_DIR / safe_name
                try:
                    f = open(file_path, 'wb')
                    uploading_files[websocket] = {
                        'filename': safe_name,
                        'file_handle': f,
                        'written_chunks': 0,
                        'total_chunks': total_chunks,
                        'file_size': file_size
                    }
                    await websocket.send(json.dumps({
                        'type': 'upload_started',
                        'filename': safe_name
                    }))
                except Exception as e:
                    await websocket.send(json.dumps({'type': 'error', 'message': f'无法创建文件: {e}'}))

            elif msg_type == 'upload_file_chunk':
                upload_info = uploading_files.get(websocket)
                if not upload_info:
                    await websocket.send(json.dumps({'type': 'error', 'message': '没有正在进行的上传'}))
                    continue
                chunk_index = data.get('chunk_index')
                chunk_data_b64 = data.get('data')
                if chunk_index is None or chunk_data_b64 is None:
                    await websocket.send(json.dumps({'type': 'error', 'message': '缺少分片数据'}))
                    continue
                try:
                    chunk_data = base64.b64decode(chunk_data_b64)
                    upload_info['file_handle'].write(chunk_data)
                    upload_info['written_chunks'] += 1
                    progress = int((upload_info['written_chunks'] / upload_info['total_chunks']) * 100)
                    await websocket.send(json.dumps({
                        'type': 'upload_progress',
                        'filename': upload_info['filename'],
                        'progress': progress,
                        'chunk': chunk_index
                    }))
                    if upload_info['written_chunks'] >= upload_info['total_chunks']:
                        upload_info['file_handle'].close()
                        filename = upload_info['filename']
                        room_id = user_room.get(websocket)
                        uploader = nicknames.get(websocket, '未知')
                        file_metadata[filename] = {
                            'uploader': uploader,
                            'room_id': room_id,
                            'size': upload_info['file_size'],
                            'upload_time': time.time()
                        }
                        del uploading_files[websocket]
                        await websocket.send(json.dumps({
                            'type': 'upload_complete',
                            'filename': filename
                        }))
                        await broadcast_file_list(room_id)
                        sys_msg = json.dumps({
                            'type': 'system',
                            'content': f"📎 {uploader} 上传了文件：{filename} ({upload_info['file_size']} 字节)"
                        })
                        if room_id is None:
                            await broadcast_to_lobby(sys_msg)
                        else:
                            await broadcast_to_room(room_id, sys_msg)
                        logger.info(f"用户 {uploader} 上传文件 {filename} 到 {'大厅' if room_id is None else f'房间{room_id}'}")
                except Exception as e:
                    await websocket.send(json.dumps({'type': 'error', 'message': f'分片写入失败: {e}'}))

            # --- 请求文件列表 ---
            elif msg_type == 'list_files_request':
                room_id = user_room.get(websocket)
                await send_file_list_to_user(websocket, room_id)

            # --- 下载文件 ---
            elif msg_type == 'download_file_request':
                filename = data.get('filename')
                if not filename:
                    await websocket.send(json.dumps({'type': 'error', 'message': '缺少文件名'}))
                    continue
                safe_name = os.path.basename(filename)
                file_path = UPLOAD_DIR / safe_name
                if not file_path.exists():
                    await websocket.send(json.dumps({'type': 'error', 'message': '文件不存在'}))
                    continue
                file_size = file_path.stat().st_size
                chunk_size = 64 * 1024
                total_chunks = (file_size + chunk_size - 1) // chunk_size
                try:
                    with open(file_path, 'rb') as f:
                        for i in range(total_chunks):
                            chunk = f.read(chunk_size)
                            b64_data = base64.b64encode(chunk).decode('ascii')
                            await websocket.send(json.dumps({
                                'type': 'download_file_chunk',
                                'filename': safe_name,
                                'chunk_index': i,
                                'total_chunks': total_chunks,
                                'data': b64_data,
                                'file_size': file_size
                            }))
                            await asyncio.sleep(0.01)
                    await websocket.send(json.dumps({
                        'type': 'download_complete',
                        'filename': safe_name
                    }))
                    logger.info(f"用户 {nicknames.get(websocket, '未知')} 下载文件 {filename}")
                except Exception as e:
                    await websocket.send(json.dumps({'type': 'error', 'message': f'下载失败: {e}'}))

            # --- 删除文件 ---
            elif msg_type == 'delete_file':
                filename = data.get('filename')
                if not filename:
                    await websocket.send(json.dumps({'type': 'error', 'message': '缺少文件名'}))
                    continue
                await delete_file(websocket, filename)

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if websocket in uploading_files:
            try:
                uploading_files[websocket]['file_handle'].close()
            except:
                pass
            del uploading_files[websocket]
        if websocket in nicknames:
            logger.info(f"用户 {nicknames[websocket]} 断开连接")
        await leave_current_room(websocket, is_disconnect=True)
        connected.discard(websocket)
        if websocket in nicknames:
            del nicknames[websocket]
        if websocket in user_room:
            del user_room[websocket]
        if websocket in client_info:
            del client_info[websocket]
        if websocket in is_admin:
            del is_admin[websocket]
        await update_lobby_users_and_rooms()

async def main():
    # 从环境变量读取端口（Render 会分配），默认 8765 用于本地测试
    port = int(os.environ.get("PORT", 8765))
    
    # 注释掉 HTTP 服务器（因为前端由 Netlify 托管）
    # http_thread = threading.Thread(target=start_http_server, args=(8080,), daemon=True)
    # http_thread.start()

    async with websockets.serve(handler, "0.0.0.0", port):
        logger.info(f"✅ WebSocket 服务器已启动，端口: {port}")
        logger.info(f"管理员密码: {ADMIN_PASSWORD}")
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
"""
ChatGPT 会话系统 - Flask 后端

职责：
1. 接收 Vue 前端发来的对话请求（/completion）
2. 调用 DeepSeek 大模型 API（OpenAI SDK，base_url 指向 https://api.deepseek.com）
3. 将用户消息与模型回复持久化到 MySQL（话题 + 消息树）
4. 以 SSE 真流式格式把回复实时返回给前端

数据库表结构见 schema.sql
"""

import json
import logging
import os
import uuid
from datetime import datetime

import pymysql
from dotenv import load_dotenv
from flask import Flask, Response, jsonify, request
from flask_cors import CORS
from openai import (
    APIConnectionError,
    APITimeoutError,
    AuthenticationError,
    OpenAI,
    RateLimitError,
)
from pymysql import MySQLError
from werkzeug.exceptions import HTTPException

# 加载 .env 中的环境变量（部署时可改用系统环境变量注入）
load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
# 开发期放开跨域；生产环境建议只允许前端域名
CORS(app)


# ------------------------------------------------------------------
# 配置（全部支持环境变量覆盖，便于部署）
# ------------------------------------------------------------------
DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "localhost"),
    "user": os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_PASSWORD", "1234"),
    "db": os.getenv("MYSQL_DB", "mysql_ai_message_data"),
    "charset": "utf8mb4",
    "cursorclass": pymysql.cursors.DictCursor,
}

# DeepSeek API Key：优先读新变量名 DEEPSEEK_API_KEY，兼容旧变量名 api_key
API_KEY = os.getenv("DEEPSEEK_API_KEY") or os.getenv("api_key")
DEEPSEEK_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
DEEPSEEK_MODEL = os.getenv("DEEPSEEK_MODEL", "deepseek-chat")
# 登录系统未实现前的默认用户 ID
DEFAULT_USER_ID = os.getenv("DEFAULT_USER_ID", "888")


# ------------------------------------------------------------------
# DeepSeek 模型调用
# ------------------------------------------------------------------
def stream_deepseek(messages):
    """调用 DeepSeek 对话补全接口（真流式），逐段产出回复文本。

    :param messages: [{"role": "user|assistant", "content": "..."}, ...]
    :yield: 模型生成的内容片段（str）
    """
    if not API_KEY:
        raise RuntimeError("未配置 DEEPSEEK_API_KEY，请在 .env 中设置")

    client = OpenAI(
        api_key=API_KEY,
        base_url=DEEPSEEK_BASE_URL,
        timeout=30.0,   # 单次请求超时 30 秒
        max_retries=2,  # 网络类错误最多自动重试 2 次
    )
    stream = client.chat.completions.create(
        model=DEEPSEEK_MODEL,
        messages=messages,
        stream=True,  # 关键：开启真流式，边生成边返回
    )
    for chunk in stream:
        if not chunk.choices:
            continue
        delta = chunk.choices[0].delta
        if delta and delta.content:
            yield delta.content


def sse_event(delta):
    """把一条增量数据包装成 SSE 事件字符串"""
    return "data: " + json.dumps({"choices": [{"delta": delta}]}) + "\n\n"


# ------------------------------------------------------------------
# 基础路由
# ------------------------------------------------------------------
@app.route("/")
def home():
    return jsonify({
        "name": "chatgpt-flask-backend",
        "status": "ok",
        "endpoints": [
            {"path": "/completion", "method": "POST", "description": "对话接口（SSE 返回）"},
            {"path": "/api/topics", "method": "GET", "description": "获取话题列表"},
            {"path": "/api/topics/messages", "method": "GET", "description": "获取指定话题的消息列表"},
        ],
    })


@app.route("/completion", methods=["POST"])
def completion():
    """核心对话接口：前端发来 {AllData: {topicId, path, submitData}}，
    后端以真流式（SSE 逐段转发）返回 DeepSeek 回复与正式 topicId。"""
    try:
        data = request.get_json(silent=True)
        if not data:
            return jsonify({"status": "error", "message": "请求体必须是 JSON"}), 400

        all_data = data.get("AllData", {})
        if not isinstance(all_data, dict):
            return jsonify({"status": "error", "message": "AllData 必须是对象"}), 400

        submit_data = all_data.get("submitData", [])
        topic_id = all_data.get("topicId") or all_data.get("topic_id")
        user_path = all_data.get("path", [])

        # 参数校验
        if not topic_id:
            return jsonify({"status": "error", "message": "Missing topic_id"}), 400
        if not isinstance(user_path, list):
            return jsonify({"status": "error", "message": "Invalid path format"}), 400
        if not isinstance(submit_data, list) or not submit_data:
            return jsonify({"status": "error", "message": "submitData 不能为空"}), 400

        # 只保留 role/content 发给模型
        messages_for_model = [
            {"role": msg["role"], "content": msg["content"]}
            for msg in submit_data
            if msg.get("role") and msg.get("content")
        ]
        if not messages_for_model:
            return jsonify({"status": "error", "message": "没有可发送给模型的消息"}), 400

        # 流式开始前：先保存用户消息，新话题在此生成正式 topic_id
        formal_topic_id = prepare_save_user_message(
            submit_data=submit_data,
            topic_id=topic_id,
            user_path=user_path,
            user_id=DEFAULT_USER_ID,
        )
        logger.info("开始流式调用 DeepSeek，topic_id=%s，消息数=%d", formal_topic_id, len(messages_for_model))

        def generate():
            """SSE 事件生成器：topicId -> 内容增量... -> [DONE]"""
            full_response = []
            error_message = None
            try:
                # 第一个事件：把正式 topic_id 告诉前端（用于临时话题迁移）
                yield sse_event({"topicId": formal_topic_id})

                # 逐段转发模型输出
                for delta in stream_deepseek(messages_for_model):
                    full_response.append(delta)
                    yield sse_event({"content": delta})

                # 流结束后保存模型回复
                save_assistant_message(
                    model_response="".join(full_response),
                    topic_id=formal_topic_id,
                    user_path=user_path,
                )
            except AuthenticationError:
                logger.exception("DeepSeek 鉴权失败")
                error_message = "API Key 无效或已过期，请检查 DEEPSEEK_API_KEY"
            except RateLimitError:
                logger.exception("DeepSeek 触发限流")
                error_message = "请求过于频繁，请稍后重试"
            except (APITimeoutError, APIConnectionError) as e:
                logger.warning("DeepSeek 请求超时或连接失败: %s", e)
                error_message = "模型响应超时，请重试"
            except Exception as e:
                logger.exception("流式对话失败")
                error_message = str(e)

            # SSE 开始后无法修改 HTTP 状态码，错误通过事件内的 error 字段传递
            if error_message:
                yield sse_event({"error": error_message})
            yield "data: [DONE]\n\n"

        response = Response(generate(), mimetype="text/event-stream")
        response.headers["Cache-Control"] = "no-cache"
        response.headers["X-Accel-Buffering"] = "no"  # 关闭 nginx 缓冲，保证逐段下发
        return response, 200

    except Exception as e:
        # 流式尚未开始（建话题/存用户消息失败），仍可正常返回 JSON 错误
        logger.exception("处理对话请求失败")
        return jsonify({
            "status": "error",
            "code": "server_error",
            "message": str(e),
        }), 500


# ------------------------------------------------------------------
# 话题 / 消息查询接口
# ------------------------------------------------------------------
@app.route("/api/topics", methods=["GET"])
def get_topics():
    """获取所有话题，按创建时间倒序"""
    connection = None
    try:
        connection = pymysql.connect(**DB_CONFIG)
        with connection.cursor() as cursor:
            cursor.execute("SELECT * FROM topics ORDER BY create_time DESC;")
            topics = cursor.fetchall()
        return jsonify({
            "status": "success",
            "message": "Topics retrieved successfully",
            "data": topics,
        }), 200
    except MySQLError as e:
        logger.exception("数据库操作失败")
        return jsonify({"status": "error", "message": "Database operation failed"}), 500
    except Exception as e:
        logger.exception("未预期错误")
        return jsonify({"status": "error", "message": "An unexpected error occurred"}), 500
    finally:
        if connection:
            connection.close()


@app.route("/api/topics/messages", methods=["GET"])
def get_topic_messages():
    """获取指定话题的全部消息（扁平列表，前端负责组树）"""
    topic_id = request.args.get("topic_id")
    if not topic_id:
        return jsonify({"error": "topic_id parameter is required"}), 400

    connection = None
    try:
        connection = pymysql.connect(**DB_CONFIG)
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT * FROM messages WHERE topic_id = %s ORDER BY id ASC;",
                topic_id,
            )
            messages = cursor.fetchall()
        return jsonify({
            "status": "success",
            "message": "Messages retrieved successfully",
            "data": messages,
        }), 200
    except MySQLError as e:
        logger.exception("数据库操作失败")
        return jsonify({"status": "error", "message": "Database operation failed"}), 500
    except Exception as e:
        logger.exception("未预期错误")
        return jsonify({"status": "error", "message": "An unexpected error occurred"}), 500
    finally:
        if connection:
            connection.close()


# ------------------------------------------------------------------
# 数据库业务逻辑
# ------------------------------------------------------------------
def get_last_user_message(submit_data):
    """从提交的消息中提取最后一条用户消息"""
    user_messages = [
        msg for msg in submit_data
        if isinstance(msg, dict) and msg.get("role") == "user"
    ]
    return user_messages[-1] if user_messages else None


def is_temp_topic(topic_id):
    """判断是否为前端创建的临时话题（temp_ 开头）"""
    return isinstance(topic_id, str) and topic_id.startswith("temp_")


def prepare_save_user_message(submit_data, topic_id, user_path, user_id):
    """新话题时创建正式 topic_id，并保存用户消息；返回 formal_topic_id"""
    if not topic_id or is_temp_topic(topic_id):
        if user_path == [0]:
            first_msg_content = submit_data[0]["content"]
            topic_title = first_msg_content[:5] + "..." if len(first_msg_content) > 5 else first_msg_content
            topic_id = create_topic(user_id, topic_title)
            if not topic_id:
                raise RuntimeError("话题创建失败")

    last_user_msg = get_last_user_message(submit_data)
    save_message_to_db(message_data=last_user_msg, topic_id=topic_id, path=user_path)
    return topic_id


def save_assistant_message(model_response, topic_id, user_path):
    """模型回复完整生成后，保存到 messages 表"""
    assistant_path = user_path + [0]
    assistant_response = {
        "role": "assistant",
        "content": model_response,
        "time": datetime.now().strftime("%Y %m.%d %H:%M"),
        "success": True,
        "response": True,
        "finish": True,
    }
    save_message_to_db(message_data=assistant_response, topic_id=topic_id, path=assistant_path)


def create_topic(user_id, title):
    """创建新话题（UUID 主键），返回正式 topic_id"""
    try:
        topic_id = f"topic_{uuid.uuid4().hex}"
        with pymysql.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO topics (topic_id, user_id, title, create_time) VALUES (%s, %s, %s, %s)",
                    (topic_id, user_id, title, datetime.now()),
                )
                conn.commit()
        return topic_id
    except Exception as e:
        logger.exception("创建话题失败")
        return None


def save_message_to_db(message_data, topic_id, path):
    """把一条消息写入 messages 表（path/parent_path 由路径数组生成）"""
    if not message_data:
        logger.warning("跳过空消息")
        return
    connection = None
    try:
        parsed_time = parse_custom_time(message_data["time"])
        path_str = "/" + "/".join(map(str, path))
        parent_path_str = "/" + "/".join(map(str, path[:-1])) if len(path) > 1 else "/"

        connection = pymysql.connect(**DB_CONFIG)
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO messages
                (topic_id, role, content, time, path, parent_path, success, response, finish)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    topic_id,
                    message_data["role"],
                    message_data["content"],
                    parsed_time,
                    path_str,
                    parent_path_str,
                    message_data.get("success", False),
                    message_data.get("response", False),
                    message_data.get("finish", False),
                ),
            )
            connection.commit()
    except Exception as e:
        logger.exception("保存消息失败")
        if connection:
            connection.rollback()
    finally:
        if connection:
            connection.close()


def parse_custom_time(time_str):
    """把前端格式 '2025 03.15 22:56' 转为 datetime 对象"""
    try:
        time_str = time_str.replace(" ", "-").replace(".", "-")
        time_str = time_str[:10] + " " + time_str[11:]
        if time_str.endswith(":00"):
            time_str = time_str[:-3]
        return datetime.strptime(time_str, "%Y-%m-%d %H:%M")
    except (ValueError, TypeError) as e:
        logger.warning("时间解析失败: %s", e)
        return None


# ------------------------------------------------------------------
# 全局错误处理
# ------------------------------------------------------------------
@app.errorhandler(Exception)
def handle_exception(e):
    if isinstance(e, HTTPException):
        return jsonify({
            "status": "error",
            "code": e.name,
            "message": e.description,
        }), e.code
    logger.exception("未捕获异常")
    return jsonify({
        "status": "error",
        "code": "server_error",
        "message": "服务器内部错误",
    }), 500


if __name__ == "__main__":
    # 开发模式；生产环境请改用 gunicorn 等 WSGI 服务器
    app.run(host="0.0.0.0", port=5000, debug=True)

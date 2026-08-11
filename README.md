# ChatGPT 会话系统 - Flask 后端

一个前后端分离的 AI 对话项目后端：Vue3 前端发起对话，Flask 后端调用 DeepSeek 大模型，并把消息持久化到 MySQL，以 SSE 格式把回复返回给前端。

## 架构

```
Vue3 前端 ──HTTP/SSE──> Flask 后端 ──OpenAI SDK──> DeepSeek API
                             │
                             └──PyMySQL──> MySQL (mysql_ai_message_data)
```

## 技术栈

- Flask + flask-cors
- OpenAI SDK（base_url 指向 DeepSeek，模型 deepseek-chat）
- PyMySQL（手写 SQL，无 ORM）
- MySQL
- python-dotenv（环境变量管理）

## 目录结构

```
DeepSeek/
├── app.py              # Flask 应用（路由 + 业务逻辑）
├── schema.sql          # MySQL 建库建表脚本
├── requirements.txt    # Python 依赖
├── .env.example        # 环境变量模板（复制为 .env 后填写）
├── .gitignore
└── backup/
    └── app_original.py # 改造前的原始文件（可安全删除）
```

## 快速启动

### 1. 准备 MySQL

```bash
mysql -u root -p < schema.sql
```

会创建数据库 `mysql_ai_message_data` 及 `topics`、`messages` 两张表。

### 2. 配置环境变量

```bash
# Windows:
copy .env.example .env
# Linux / macOS:
cp .env.example .env
```

编辑 `.env`，填写你的 DeepSeek API Key（在 https://platform.deepseek.com 申请）：

```
DEEPSEEK_API_KEY=sk-你的真实Key
```

### 3. 安装依赖并启动

```bash
pip install -r requirements.txt
python app.py
```

服务默认运行在 `http://127.0.0.1:5000`。

### 4. 启动前端（可选）

```bash
cd chatgpt-frontend-vue3-main
npm install
npm run serve
```

前端会连接后端的 `http://127.0.0.1:5000`。

## API 文档

### POST /completion 对话接口

请求体：

```json
{
  "AllData": {
    "topicId": "temp_1710000000000",
    "path": [0],
    "submitData": [
      {"role": "user", "content": "你好"}
    ]
  }
}
```

返回（SSE 真流式，`text/event-stream`）：第一个事件携带正式 `topic_id`，随后每个事件携带一段回复增量，最后以 `[DONE]` 结束：

```
data: {"choices": [{"delta": {"topicId": "topic_abc123"}}]}

data: {"choices": [{"delta": {"content": "你好"}}]}

data: {"choices": [{"delta": {"content": "！"}}]}

data: [DONE]
```

说明：

- 新话题（`temp_` 开头）会在首次对话时自动创建正式 `topic_id`，随第一条 SSE 数据返回，前端据此把临时话题迁移为正式话题。
- 用户消息在流式开始前写入 MySQL，模型回复在流结束后写入 MySQL。
- 流式过程中出错时（如 Key 过期、限流、超时），错误通过 `delta.error` 字段下发，随后仍以 `[DONE]` 结束。

## 流式输出说明（伪流式 vs 真流式）

改造前是"伪流式"：后端把 DeepSeek 的整段回复等完后，一次性放进一个 SSE 事件返回，前端拿到完整文本后才开始渲染。用户看到的是"等待很久 → 突然出现整段文字"。

改造后是"真流式"：后端以 `stream=True` 请求 DeepSeek，模型每生成一段内容就立即通过 SSE 事件转发，前端收到一段追加一段，呈现逐字输出的打字机效果。

| | 伪流式（改造前） | 真流式（改造后） |
|---|---|---|
| 后端请求 | `stream=False`，等完整回复 | `stream=True`，边生成边转发 |
| 首字延迟 | 完整推理时间 | 首个 token 生成即返回 |
| SSE 事件 | 1 个内容事件 + `[DONE]` | topicId 事件 + 多个内容增量事件 + `[DONE]` |
| 前端体验 | 等待后整段出现 | 实时逐字输出 |
| 错误处理 | 可返回 HTTP 401/429/504 | 流开始后只能用 `delta.error` 事件传递 |

### GET /api/topics 话题列表

返回：

```json
{
  "status": "success",
  "message": "Topics retrieved successfully",
  "data": [
    {"topic_id": "topic_abc123", "user_id": 888, "title": "你好...", "create_time": "2026-08-10 10:00:00", "is_temp": 0}
  ]
}
```

### GET /api/topics/messages?topic_id=xxx 话题消息

返回扁平消息列表（前端负责组树）：

```json
{
  "status": "success",
  "message": "Messages retrieved successfully",
  "data": [
    {
      "id": 1,
      "topic_id": "topic_abc123",
      "role": "user",
      "content": "你好",
      "time": "2026-08-10 10:00:00",
      "path": "/0",
      "parent_path": "/",
      "success": 1,
      "response": 0,
      "finish": 0
    }
  ]
}
```

## 错误码

| HTTP 状态 | code | 含义 | 处理建议 |
|---|---|---|---|
| 400 | - | 参数缺失/格式错误 | 检查请求体 |
| 401 | auth_error | DeepSeek API Key 无效或过期 | 检查/更换 `.env` 中的 DEEPSEEK_API_KEY |
| 429 | rate_limited | 触发 DeepSeek 限流 | 稍后重试或降低请求频率 |
| 504 | timeout | 模型响应超时或连接失败 | 检查网络，稍后重试 |
| 500 | server_error | 服务器内部错误 | 查看后端日志 |

> 注意：`/completion` 一旦开始流式输出，HTTP 状态码已固定为 200，期间发生的鉴权失败、限流、超时等错误会通过 SSE 事件中的 `delta.error` 字段下发，前端据此提示用户。

## 密钥安全说明

- API Key 只存在于后端 `.env` 或系统环境变量中，**前端不接触 Key**。
- `.env` 已被 `.gitignore` 排除，不要提交到 git。
- 生产环境建议：用系统环境变量 / 云厂商密钥管理（K8s Secret、Secret Manager 等）注入，不要写死在代码里。
- Key 过期或泄露后立即在 DeepSeek 平台轮换。

## 常见问题

1. **报错 AuthenticationError / 401**：`.env` 中 Key 无效，检查是否填了新申请的 Key。
2. **报错 RateLimitError / 429**：请求太频繁，等一分钟再试，或检查套餐配额。
3. **数据库连接失败**：确认 MySQL 已启动、`schema.sql` 已执行、`.env` 中 MySQL 账号密码正确。

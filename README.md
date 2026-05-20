# 多进程任务队列服务

一个使用Go + SQLite实现的任务队列服务，支持任务持久化、优先级调度和Worker并发控制。

## 功能特性

- **多队列优先级调度**: 支持 high/default/low 三个命名队列，按优先级顺序处理
- **任务持久化**: 使用SQLite存储任务，服务重启后自动恢复未完成任务
- **Worker并发控制**: 可配置Worker数量，并发处理任务
- **原子取任务**: 一条SQL完成取任务+锁定，保证互斥执行
- **智能重启恢复**: running状态任务根据重试次数自动重置pending或移入死信队列
- **延迟任务**: 支持配置延迟时间，任务在指定时间后才变为可执行
- **死信队列**: 超过最大重试次数的任务自动移入死信队列，支持分页查询
- **任务取消**: 支持取消pending状态的任务
- **HTTP回调**: Worker执行任务时调用任务指定的HTTP回调URL

## 启动服务

```bash
go run main.go --workers 4
```

### 命令行参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--workers` | 1 | Worker协程数量 |
| `--delay` | 0 | 任务延迟执行时间（秒） |
| `--addr` | :8080 | HTTP服务监听地址 |
| `--db` | jobs.db | SQLite数据库文件路径 |

### 示例

```bash
# 启动4个Worker，延迟5秒执行
go run main.go --workers 4 --delay 5

# 自定义端口和数据库路径
go run main.go --workers 2 --addr :9000 --db /data/tasks.db
```

## API 接口

### 1. 提交任务

**POST /jobs**

提交一个新任务到队列。

#### 请求体

```json
{
  "queue": "default",
  "payload": {
    "key": "value",
    "data": "any json data"
  },
  "callback_url": "http://localhost:9000/callback",
  "timeout": 30,
  "max_retries": 3
}
```

#### 字段说明

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `queue` | string | 否 | 队列名称: high/default/low，默认default |
| `payload` | any | 是 | 任务数据，任意JSON格式 |
| `callback_url` | string | 是 | 任务执行时的HTTP回调地址 |
| `timeout` | int | 否 | 回调超时时间（秒），默认30 |
| `max_retries` | int | 否 | 最大重试次数，默认0 |

#### 响应

```json
{
  "id": "a1b2c3d4e5f6...",
  "status": "pending",
  "queue": "default",
  "created": "2024-05-20T10:00:00Z"
}
```

#### 示例

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "high",
    "payload": {"user_id": 123, "action": "send_email"},
    "callback_url": "http://localhost:9000/api/execute",
    "timeout": 10,
    "max_retries": 3
  }'
```

### 2. 取消任务

**DELETE /jobs/:id**

取消一个pending状态的任务。

#### 响应

```json
{
  "id": "a1b2c3d4e5f6...",
  "status": "canceled",
  "message": "job canceled"
}
```

#### 示例

```bash
curl -X DELETE http://localhost:8080/jobs/a1b2c3d4e5f6
```

### 3. 查询死信队列（支持分页）

**GET /jobs/dead?page=1&size=50**

获取所有超过最大重试次数的死信任务，支持分页。

#### Query参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `page` | 1 | 页码，从1开始 |
| `size` | 50 | 每页条数，最大100 |

#### 响应

```json
{
  "data": [
    {
      "id": "a1b2c3d4e5f6...",
      "queue": "default",
      "payload": {...},
      "callback_url": "http://localhost:9000/callback",
      "timeout": 30,
      "max_retries": 3,
      "retries": 3,
      "status": "dead",
      "worker_id": "worker-0",
      "created_at": "2024-05-20T10:00:00Z",
      "run_at": "2024-05-20T10:00:00Z",
      "started_at": "2024-05-20T10:00:05Z",
      "completed_at": "2024-05-20T10:00:10Z",
      "error": "callback failed with status 500: ..."
    }
  ],
  "page": 1,
  "size": 50,
  "total": 100,
  "pages": 2
}
```

#### 示例

```bash
# 第1页，每页10条
curl "http://localhost:8080/jobs/dead?page=1&size=10"

# 第2页，每页50条
curl "http://localhost:8080/jobs/dead?page=2&size=50"
```

## 任务状态

| 状态 | 说明 |
|------|------|
| `pending` | 等待执行 |
| `running` | 正在执行 |
| `completed` | 执行成功 |
| `dead` | 超过最大重试次数，移入死信队列 |
| `canceled` | 已取消 |

## 核心实现说明

### 原子取任务SQL

使用一条UPDATE语句完成任务领取和锁定，保证原子性：

```sql
UPDATE jobs SET status = 'running', started_at = datetime('now'), worker_id = ?
WHERE id = (
    SELECT id FROM jobs
    WHERE status = 'pending' AND queue = ? AND run_at <= datetime('now')
    ORDER BY created_at ASC LIMIT 1
)
```

### 重启恢复逻辑

服务启动时自动扫描running状态的任务：
- `retries < max_retries`: 重置为pending状态，继续重试
- `retries >= max_retries`: 移入死信队列，不再重试

### 重试策略

- 任务失败后重试次数+1
- 第n次重试前等待 n*5 秒（指数退避）
- 达到最大重试次数后移入死信队列

## 任务执行流程

1. 客户端通过 `POST /jobs` 提交任务
2. 任务以 `pending` 状态存入SQLite
3. Worker按优先级（high > default > low）轮询获取任务
4. 通过原子UPDATE SQL领取任务并锁定
5. Worker调用任务的 `callback_url` 发送POST请求
6. 回调成功：任务标记为 `completed`
7. 回调失败：
   - 未超过重试次数：标记为 `pending`，延迟后重试
   - 超过重试次数：标记为 `dead`，移入死信队列

## 回调请求说明

Worker执行任务时会向 `callback_url` 发送POST请求：

- **Method**: POST
- **Content-Type**: application/json
- **Headers**:
  - `X-Job-ID`: 任务ID
  - `X-Job-Queue`: 队列名称
- **Body**: 任务的payload字段内容

回调返回状态码 >= 400 视为执行失败。

## 数据库表结构

```sql
CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    payload TEXT NOT NULL,
    callback_url TEXT NOT NULL,
    timeout INTEGER NOT NULL DEFAULT 30,
    max_retries INTEGER NOT NULL DEFAULT 0,
    retries INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    worker_id TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    run_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at DATETIME,
    completed_at DATETIME,
    error TEXT
);
```

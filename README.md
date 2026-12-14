<p align="right"><a href="#简体中文">简体中文</a> | <a href="#english">English</a></p>

# ocr · 智能图文识别服务

> 自托管的 Web OCR 服务：上传图片或 PDF，调用 OpenAI 兼容的多模态接口识别为 Markdown，实时查看进度，按页配额计量。

![License](https://img.shields.io/badge/license-GPL--3.0-blue)
![Python](https://img.shields.io/badge/python-3.11%2B-3776AB)
![Docker](https://img.shields.io/badge/docker-compose-2496ED)
![CI](https://github.com/Qianxia666/ocr/actions/workflows/ci.yml/badge.svg)

- 仓库：<https://github.com/Qianxia666/ocr>
- 问题反馈：<https://github.com/Qianxia666/ocr/issues>
- 安全漏洞：请勿开公开 Issue，见 [SECURITY.md](SECURITY.md)
- 上游项目：[gua12345/web_oai_ocr](https://github.com/gua12345/web_oai_ocr)

<a id="简体中文"></a>

## 简体中文

### 项目简介

OCR 服务把「图片 / 扫描件 / PDF → 可编辑 Markdown」这件事做成一个可自托管的 Web 应用：后端是一套 FastAPI + SQLite 的异步任务系统，识别能力完全依赖你自备的 OpenAI 兼容多模态接口。适合需要把票据、论文、报告批量转成 Markdown、又不希望把文件交给第三方 SaaS 的个人与团队。

与直接调一次模型 API 的脚本相比，它多的是工程外壳：双工作池队列、按页配额与兑换码、会话登录、实时进度推送、重启后任务恢复、管理后台和可用的 HTTP / WebSocket 接口。

### 核心特性

- **双工作池异步队列** — 图片与 PDF 各有一个工作者池，初始规模取 `IMAGE_CONCURRENCY` / `PDF_CONCURRENCY`（默认各 2），可扩容至配置值的 2 倍且封顶 32 个。
- **按页配额，原子预占** — 配额检查与扣减由单条条件 `UPDATE`（`total_pages - used_pages >= ?`）完成，并发提交不会超额；提交失败或任务无法恢复时按未处理页数退回。
- **实时进度** — WebSocket `/ws` 支持 `subscribe_task` 订阅单个任务，推送任务级与页级状态；页面同时保留 HTTP 轮询作为兜底。
- **重启可恢复** — 启动时从 SQLite 与检查点目录恢复未完成任务，无法恢复的任务置为失败并触发配额退回。
- **账户与配额体系** — 注册、登录、登出、Session 会话、兑换码、注册令牌、用户协议、公告与广播条，首个注册账号自动成为管理员。
- **管理后台** — 用户与配额调整、兑换码、注册令牌、任务列表与强制取消、系统资源与错误率视图、并发与超时等参数在线调整。
- **结构化 Markdown 输出** — 固定 system prompt 要求输出 Markdown 标题 / 列表 / 表格与 LaTeX 公式，并自动去掉模型额外包裹的代码围栏。
- **一键部署形态** — 单镜像 Dockerfile（非 root、UID 10001、内置 healthcheck）与 `docker-compose.yml`，数据落在宿主机 `data/` 目录。
- **接口防护** — 登录限速、同 IP 多账号检测、可选 Cloudflare Turnstile、Origin 同源校验、基线安全响应头、上游地址白名单与错误信息脱敏。

### 工作原理

```mermaid
flowchart TD
    U["浏览器 / HTTP API"] --> R["FastAPI 路由层"]
    R --> A{"会话校验 ocr_session"}
    A -- "未登录" --> L["302 到 /login"]
    A -- "已登录" --> Q["配额原子预占"]
    Q --> T["任务入队"]
    T --> I["图片工作池"]
    T --> P["PDF 工作池"]
    P --> X["PyMuPDF 逐页渲染"]
    X --> G["页级并发处理"]
    I --> G
    G --> M["OpenAI 兼容多模态接口"]
    M --> D[("SQLite")]
    G --> D
    D --> W["WebSocket 进度推送"]
    W --> U
    D --> E["导出 md / txt / json"]
```

1. 请求先过 Session 校验，再按待处理页数原子预占配额；配额不足直接 403。图片任务在落盘前完成预占，PDF 必须先解析页数，因此会先落临时文件、预占失败时一并清理。
2. 上传内容按 1 MiB 分块落盘到临时文件，累计超限立即中断并清理。
3. 图片任务直接进入图片队列；PDF 先解析页数，再进入 PDF 队列，由工作池逐页渲染为图片。
4. 页级并发受 `CONCURRENCY` 与 `BATCH_SIZE` 约束，每页调用一次 `POST {API_BASE_URL}/v1/chat/completions`。
5. 结果写入 `tasks` / `page_results`，同时通过 WebSocket 推给订阅了该任务的客户端。
6. 任务完成即可导出；未完成的页在任务被取消或无法恢复时按页退回配额。

### 快速开始

#### 方式一：Docker Compose（推荐）

```bash
git clone https://github.com/Qianxia666/ocr.git
cd ocr
cp .env.example .env
# 编辑 .env，至少填写 OPENAI_API_KEY、MODEL、PASSWORD
```

```bash
# 仅 Linux 需要：容器以 UID 10001 运行，先对齐宿主机目录属主
mkdir -p data && sudo chown -R 10001:10001 data

docker compose up -d --build
docker compose ps
```

`PASSWORD` 在 Compose 下是**必填项**（`docker-compose.yml` 用 `${PASSWORD:?...}` 校验），未填写会在变量插值阶段直接失败并提示 `PASSWORD must be set in .env or shell environment`，不会回退到任何默认值。

#### 方式二：本地直接运行

需要 Python 3.11 及以上（代码使用 `datetime.UTC`；CI 覆盖 3.11 / 3.12，镜像基于 3.12）。

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python main.py                     # 监听 0.0.0.0:54188
python main.py --port 8000         # 换端口
```

本地直接运行不要求 `.env`：缺少 `.env` 时 `PASSWORD` 为空串，服务照常启动，主页为 `/`；缺少 API Key 只影响 OCR 调用本身，不影响启动与探活。

#### 验证安装

```bash
curl -fsS http://localhost:54188/healthz
# {"status":"healthy","timestamp":"..."}
```

`/healthz` 与 `/health` 均无需登录，内部会探测任务管理器与 SQLite 连接；不健康时返回 503 与 `{"status":"unhealthy","reason":"..."}`。

### 配置项

配置全部来自环境变量，`.env` 由 `python-dotenv` 在启动时加载。下表默认值取自代码（`main.py`、`core/runtime_settings.py`、`core/auth.py`、`core/url_security.py`）。

**基础与服务**

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `API_BASE_URL` | `https://api.openai.com` | 接口根地址，**不要带 `/v1`**，程序自行拼接 `/v1/chat/completions` |
| `OPENAI_API_KEY` | 空 | 上游密钥，缺失时 OCR 调用报「API密钥未配置」 |
| `MODEL` | `gpt-4o` | 模型名，必须支持图片输入 |
| `PASSWORD` | 空 | URL 访问前缀，不是登录密码；Compose 部署下必填 |
| `PORT` | `54188` | 服务监听端口，`python main.py --port` 可覆盖 |
| `HOST_PORT` | `54188` | Compose 映射到宿主机的端口 |
| `TITLE` | `智能图文识别服务` | 页面标题 |
| `FAVICON_URL` | `/static/favicon.ico` | 站点图标 |
| `BACK_URL` | 空 | 工作台「返回」按钮跳转地址，留空则用当前路径推导 API 前缀 |
| `CORS_ORIGINS` | 空（等于 `*`） | 逗号分隔的允许来源；含 `*` 时不启用凭证 |
| `DATABASE_PATH` | `data/tasks.db` | SQLite 路径，Compose 内固定为 `/app/data/tasks.db` |
| `RECOVERY_DB_PATH` | `data/recovery.db` | 任务恢复库路径，Compose 内为 `/app/data/recovery.db` |
| `CHECKPOINT_DIR` | `data/checkpoints` | 检查点目录，Compose 内为 `/app/data/checkpoints` |

**识别、并发与限制**

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `CONCURRENCY` | `5` | 单个任务内的页级并发上限 |
| `IMAGE_CONCURRENCY` | `2` | 图片工作池初始规模（Compose 未透传） |
| `PDF_CONCURRENCY` | `2` | PDF 工作池初始规模（Compose 未透传） |
| `MAX_RETRIES` | `5` | 单页 OCR 的最大尝试次数 |
| `PDF_DPI` | `200` | PDF 渲染 DPI，越大越清晰也越慢（下限 72） |
| `BATCH_SIZE` | `8` | 分批处理的页数 |
| `IMAGE_COMPRESSION_RATIO` | `0.2` | 图片目标体积比例（0.1–1.0，1.0 表示不压缩）；`.env.example` 写的是 `0.5`（Compose 未透传） |
| `MAX_IMAGE_SIZE_MB` | `50` | 单张图片大小上限 |
| `MAX_PDF_SIZE_MB` | `200` | 单个 PDF 大小上限 |
| `MAX_PDF_PAGES` | `500` | 单个 PDF 页数上限 |
| `API_TIMEOUT` | `300` | OCR 调用超时（秒，Compose 未透传） |
| `API_REQUEST_TIMEOUT` | `300` | 单次 HTTP 请求超时（秒，Compose 未透传） |
| `FRONTEND_POLL_TIMEOUT` | `300` | 前端轮询超时（秒，Compose 未透传） |

**安全、限速与网络**

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SESSION_COOKIE_SECURE` | 代码 `true`；`.env.example` 与 Compose 为 `false` | Session Cookie 是否带 `Secure`；启用 HTTPS 后必须为 `true` |
| `TRUST_PROXY_HEADERS` | `false` | 是否信任反向代理头；开启后只取 `X-Forwarded-For` 最右一跳，再回退 `X-Real-IP` |
| `TURNSTILE_ENABLED` | `false` | 登录 / 注册的人机验证开关 |
| `TURNSTILE_SITE_KEY` | 空 | 启用时必填 |
| `TURNSTILE_SECRET_KEY` | 空 | 启用时必填，缺失会导致验证直接失败 |
| `LOGIN_RATE_LIMIT_ENABLED` | `true` | 登录服务端限速（进程内滑动窗口，按客户端 IP 计数） |
| `LOGIN_RATE_LIMIT_MAX` | `10` | 窗口内允许的尝试次数，超限返回 429 + `Retry-After` |
| `LOGIN_RATE_LIMIT_WINDOW` | `60` | 滑动窗口长度（秒） |
| `IP_ABUSE_DETECTION_ENABLED` | `false` | 同 IP 多账号检测（默认关闭，避免 NAT/共享出口误伤） |
| `IP_ABUSE_ACCOUNTS_THRESHOLD` | `3` | 同一 IP 的账号数阈值 |
| `IP_ABUSE_DAYS_WINDOW` | `7` | 检测时间窗口（天） |
| `WS_MAX_CONNECTIONS` | `500` | WebSocket 并发连接上限，超出以 `1013` 关闭 |
| `IMG_MAX_PIXELS` | `50000000` | 解码前的像素上限，用于拦截解压炸弹（Compose 未透传） |
| `ALLOWED_API_BASE_HOSTS` | 空 | 追加 `API_BASE_URL` 主机白名单，逗号分隔，以 `.` 开头表示后缀匹配（Compose 未透传） |
| `ALLOW_HTTP_API_BASE_URL` | 空 | 设为 `1` 才允许 `http://` 上游，且目标必须是回环地址（本地模型场景） |
| `DEBUG` | 空 | 设为真值时开放 `/test-login` 调试页，否则该路径 404 |
| `OCR_ALLOW_ORIGIN_CHECK_DISABLED` | 空 | 仅隔离测试用：关闭 Origin 同源校验（历史名 `DISABLE_ORIGIN_CHECK`） |

`API_BASE_URL` 的主机白名单默认只有 `api.openai.com` 与 `api.siliconflow.cn`；换用其它服务商必须写 `ALLOWED_API_BASE_HOSTS`，否则 OCR 直接失败。

### 使用指南

**首次登录**

1. 浏览器打开 `http://localhost:54188`。未登录时展示落地页，`/login` 是登录页，`/register` 是注册页。
2. 注册的第一个账号自动成为管理员，并被分配 1,000,000 页配额。
3. 之后注册的普通用户默认配额为 **0 页**，需要管理员在「用户管理」中调整，或通过兑换码兑换。
4. 注册默认开放（`system_settings.registration_enabled = true`）；在「系统设置 → 注册功能」关闭后，只能凭注册令牌注册，令牌可设置有效期与最大使用次数。

**`PASSWORD` 前缀**

`PASSWORD` 是 URL 路径前缀，不是登录密码。设 `PASSWORD=myocr` 后：

| 路径 | 说明 |
| --- | --- |
| `/` | 未登录显示落地页；已登录 302 到 `/myocr` |
| `/login`、`/register` | 始终不带前缀 |
| `/admin` 及其子页 | 不带前缀也可访问（同时存在 `/myocr/admin`） |
| `/myocr` | 工作台 |
| `/myocr/api/...`、`/myocr/ws` | 业务接口与 WebSocket 都要加前缀，只有 `/api/auth/login`、`/api/auth/register`、`/api/user-agreement/current`、`/api/registration/validate-token` 例外 |

**Turnstile**

开启后登录与注册请求需额外携带 `turnstile_token`。管理后台的开关是**内存级覆盖**（重启后回到 `TURNSTILE_ENABLED`），Site Key / Secret Key 需要已经存在；只开开关不配密钥会让验证恒失败并提示「人机验证配置错误」。

**IP 滥用检测**

后台任务每 5 分钟扫描一次：若某 IP 在窗口期内的不同账号数达到阈值，且该 IP 下没有管理员账号，则把这些账号全部置为禁用。仅在检测到这些账号提交过任务后才会被统计。

### API

所有路径省略 `PASSWORD` 前缀（设为 `/abc` 时实际为 `/abc/api/...`）。完整签名与在线调试见 `/docs`（FastAPI 自动生成的 OpenAPI 文档）。

**公开接口（始终无前缀）**

| 方法 | 路径 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| `GET` | `/healthz`、`/health` | 无 | 探活，探测任务管理器与 SQLite |
| `GET` | `/` | 无 | 落地页；已登录且设了 `PASSWORD` 时 302 |
| `GET` | `/login`、`/register` | 无 | 登录页 / 注册页（`?token=` 预填注册令牌） |
| `POST` | `/api/auth/login` | 无 | 登录，成功后写 `ocr_session` |
| `POST` | `/api/auth/register` | 无 | 注册；开放注册关闭时必须带 `token` |
| `GET` | `/api/user-agreement/current` | 无 | 当前生效的用户协议 |
| `GET` | `/api/registration/validate-token` | 无 | 校验注册令牌 |
| `GET` | `/docs` | 无 | OpenAPI 文档 |

**任务与账户（带前缀）**

| 方法 | 路径 | 鉴权 | 说明 |
| --- | --- | --- | --- |
| `POST` | `/process/image` | 登录 | 表单字段 `file`，占 1 页配额，前端工作台使用该接口 |
| `POST` | `/process/pdf` | 登录 | 表单字段 `file`，先解析页数再按页预占 |
| `POST` | `/api/tasks/image` | 登录 | 与 `/process/image` 同源逻辑 |
| `POST` | `/api/tasks/pdf` | 登录 | 与 `/process/pdf` 同源逻辑 |
| `POST` | `/api/async/image` | 登录 | 异步提交，响应含 `endpoints` 提示 |
| `POST` | `/api/async/pdf` | 登录 | 异步提交，返回页数与预计耗时 |
| `POST` | `/api/async/batch` | 登录 | 字段名 `files`，单次最多 20 个文件 |
| `POST` | `/api/tasks/batch/status` | 登录 | JSON `{"task_ids": [...]}`，最多 50 个 |
| `GET` | `/api/tasks` | 登录 | 本人任务列表，参数 `status` / `limit` / `offset` |
| `GET` | `/api/tasks/{task_id}` | 属主或管理员 | 任务信息 |
| `GET` | `/api/tasks/{task_id}/result` | 属主或管理员 | 识别结果 |
| `GET` | `/api/tasks/{task_id}/progress` | 属主或管理员 | 进度明细 |
| `GET` | `/api/tasks/{task_id}/batches` | 属主或管理员 | 批次信息 |
| `GET` | `/api/tasks/{task_id}/pages` | 属主或管理员 | 全部页结果与统计 |
| `GET` | `/api/tasks/{task_id}/pages/{n}` | 属主或管理员 | 单页结果 |
| `GET` | `/api/tasks/{task_id}/export` | 属主或管理员 | 参数 `format` 取 `json` / `txt` / `md`，仅 `completed` 状态可导出 |
| `GET` | `/api/user/current`、`/api/user/quota`、`/api/user/history` | 登录 | 当前用户、配额、兑换历史 |
| `POST` | `/api/user/redeem` | 登录 | JSON `{"code": "..."}` |
| `POST` | `/api/auth/logout` | 登录 | 清 Cookie 并作废会话 |
| `GET` | `/api/frontend/config` | 无 | 前端使用的超时与大小限制 |
| `GET` | `/api/announcement/config`、`/api/broadcast/config` | 无 | 公告 / 广播条配置 |
| `WS` | `/ws` | 登录（握手前校验） | 进度推送 |

非属主访问任务接口统一返回 404，而不是 403。

**管理接口（带前缀，需管理员）**

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/admin/stats` | 用户数、管理员数、发放 / 使用页数、兑换码统计 |
| `GET` | `/api/admin/users/list` | 用户列表，支持 `search`（用户名或 UUID） |
| `POST` | `/api/admin/users/{user_id}/quota` | JSON `action` 取 `set` 或 `add`，另带 `pages` |
| `POST` | `/api/admin/users/{user_id}/disable`、`/enable` | 禁用 / 启用用户（不能禁用自己） |
| `POST` | `/api/admin/codes/generate` | 生成兑换码，支持 `batch_count` 批量（≤100） |
| `GET` | `/api/admin/codes/list`、`/api/admin/codes/history` | 兑换码与兑换记录 |
| `POST` | `/api/admin/codes/{code}/deactivate`、`/activate` | 禁用 / 启用兑换码 |
| `POST` | `/api/admin/registration-tokens/create` | 生成注册令牌，返回可直接使用的注册链接 |
| `GET` | `/api/admin/registration-tokens/list`、`/history` | 令牌列表 / 使用历史 |
| `POST` | `/api/admin/registration-tokens/{token}/toggle` | 启用 / 禁用令牌 |
| `DELETE` | `/api/admin/registration-tokens/{token}` | 删除令牌 |
| `GET` `POST` | `/api/admin/settings/registration` | 注册开关（持久化到数据库） |
| `GET` `POST` | `/api/admin/settings/turnstile` | Turnstile 开关（运行时生效） |
| `GET` `POST` | `/api/admin/settings/turnstile/config` | Site Key / Secret Key 运行时配置 |
| `POST` | `/api/admin/settings/turnstile/config/reset` | 恢复为 ENV 值 |
| `GET` `POST` | `/api/admin/settings/api-config` | 上游地址 / Key / 模型运行时配置，Key 掩码返回 |
| `POST` | `/api/admin/settings/api-config/reset` | 恢复为 ENV 值 |
| `GET` `POST` | `/api/admin/settings/ip-abuse` | 同 IP 检测开关、阈值、窗口 |
| `GET` `POST` | `/api/admin/settings/config` | 并发 / 超时 / 大小限制（仅内存，重启失效） |
| `POST` | `/api/admin/settings/broadcast`、`/announcement` | 广播条 / 公告 |
| `GET` `POST` | `/api/admin/settings/user-agreement` | 用户协议 |
| `GET` | `/api/admin/tasks/list`、`/api/admin/tasks/stats` | 全部任务与统计 |
| `POST` | `/api/admin/tasks/{task_id}/cancel` | 强制取消任务 |
| `GET` | `/api/admin/tasks/{task_id}/content` | 管理员查看任务逐页内容 |
| `GET` | `/api/system/health`、`/metrics`、`/recovery`、`/stats` | 系统健康、指标、恢复与错误统计、任务系统快照 |

示例（假设 `PASSWORD=abc`，未启用 Turnstile）：

```bash
HOST=http://localhost:54188
PREFIX=/abc

curl -c cookies.txt -X POST "$HOST/api/auth/login" \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"your-password"}'

curl -b cookies.txt -X POST "$HOST$PREFIX/process/image" -F "file=@page.png"
curl -b cookies.txt "$HOST$PREFIX/api/tasks/<task_id>"
curl -b cookies.txt -OJ "$HOST$PREFIX/api/tasks/<task_id>/export?format=md"
```

**WebSocket 消息**

```json
{"type": "subscribe_task", "task_id": "<task_id>"}
{"type": "unsubscribe_task", "task_id": "<task_id>"}
{"type": "ping"}
```

服务端返回 `task_subscribed`、`task_status_response`、`pong` 等消息，并在任务进度变化时主动推送。单条消息上限 64 KiB（超出以 `1009` 关闭），10 秒内超过 120 条以 `1008` 关闭。

### 安全设计

以下均为代码中真实存在的机制，未做第三方安全审计。

- **会话** — Cookie 名 `ocr_session`，`HttpOnly` + `SameSite=Lax`，有效期 7 天；数据库只保存 token 的 SHA-256 摘要。`Secure` 属性由 `SESSION_COOKIE_SECURE` 控制，代码缺省为 `true`。
- **口令存储** — 优先 bcrypt；超过 72 字节的密码先做 SHA-256 预摘要再交给 bcrypt；未安装 bcrypt 时回退 scrypt。
- **配额并发** — 预占使用单条条件 `UPDATE`，不存在「先查后扣」的竞态。
- **上传处理** — 1 MiB 分块落盘，超限中断并删除临时文件；空文件直接 400；解码前按 `IMG_MAX_PIXELS` 限制像素总量。
- **同源校验** — 对 `POST/PUT/PATCH/DELETE` 校验 `Origin`（缺失回退 `Referer`）与 `Host` 是否同源，不一致返回 403。豁免：两者都缺失的非浏览器请求、`CORS_ORIGINS` 中显式列出的来源、显式开关 `OCR_ALLOW_ORIGIN_CHECK_DISABLED`。
- **安全响应头** — `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`、`Permissions-Policy`、CSP 仅下发 `frame-ancestors 'none'; base-uri 'self'`（模板含内联脚本，未加严 `script-src`）。
- **登录限速** — 按 `客户端 IP` 计数（不拼用户名，避免攻击者用受害者用户名定向锁号），超限返回 429 与 `Retry-After`。计数在进程内，多 worker 时实际额度约为 `MAX × worker 数`。
- **上游 SSRF 收敛** — `API_BASE_URL` 必须为 `https`、无 userinfo、主机在白名单内，且域名解析结果必须落在公网地址段；`http` 仅在 `ALLOW_HTTP_API_BASE_URL=1` 且目标为回环地址时放行。
- **错误脱敏** — 500 响应固定为通用文案并附 `X-Error-Code`，异常原文只进服务端日志；批量接口仅回显白名单内的 4xx 文案。
- **WebSocket** — 先鉴权再 `accept()`，未登录以 `4401` 关闭，连接数超限以 `1013` 关闭；连接与订阅均绑定用户身份。
- **前端输出** — Markdown 渲染结果统一经 `sanitize.js` 的 `purifyHtml()`（DOMPurify 白名单）写入 `innerHTML`，纯文本字段经 `escapeHtml()`；DOMPurify 不可用时降级为纯文本。
- **容器** — 以 UID/GID 10001 的非 root 用户运行，`/app/data` 与 `/app/tmp` 权限 `700`。

已知边界：未实现 per-request CSRF token，防护依赖 `SameSite=Lax` + 同源校验两层；`core/content_moderator.py` 尚未接入任务流水线。

### 项目结构

<details>
<summary>展开目录树</summary>

```text
.
├── main.py                       # 应用装配、中间件、账户/配额/管理 API、启动入口
├── core/
│   ├── routes/
│   │   ├── _common.py            # 上传落盘、任务守卫、统一 500 出口
│   │   ├── ui_websocket_routes.py# 页面路由与 /ws
│   │   ├── task_basic_routes.py  # 同步提交与任务查询
│   │   ├── task_advanced_routes.py # 批量、导出、管理员任务接口
│   │   └── system_routes.py      # /healthz 与系统指标
│   ├── auth.py                   # 会话、注册、配额预占
│   ├── password_hashing.py       # bcrypt / scrypt
│   ├── task_manager.py           # 双工作池调度
│   ├── task_queue.py             # 队列与数据库恢复
│   ├── page_processor.py         # 分批与页级并发处理
│   ├── ocr_client.py             # 上游 HTTP 客户端
│   ├── ocr_policy.py             # prompt 与超时解析
│   ├── image_utils.py            # 像素上限、压缩、data URL
│   ├── websocket_manager.py      # 连接注册、订阅与推送
│   ├── progress_tracker.py       # 进度聚合
│   ├── recovery_manager.py       # 检查点与任务恢复
│   ├── rate_limit.py             # 登录滑动窗口限速
│   ├── runtime_settings.py       # 运行时配置对象
│   ├── url_security.py           # 上游地址白名单
│   ├── public_errors.py          # 对外错误文案收敛
│   ├── log_redaction.py          # 日志脱敏
│   ├── content_moderator.py      # 内容审核（尚未接入流水线）
│   ├── error_handler.py / timeout_manager.py / system_monitor.py
│   └── system_integration.py / aiosqlite_compat.py
├── models/
│   ├── database.py               # 建表、用户/任务/兑换码/令牌/IP 跟踪模型
│   ├── user.py                   # 用户、会话、配额
│   └── websocket_messages.py
├── templates/                    # landing / login / register / web / admin_*
├── static/                       # sanitize.js、toast.js、dialog.js、vendor/tailwindcss
├── tests/                        # pytest（临时数据库，不写 data/）
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── pytest.ini / ruff.toml
└── .github/workflows/ci.yml
```

</details>

### 常见问题

**换用非 OpenAI 服务商后 OCR 报「host 不在白名单」？**

`core/url_security.py` 默认只允许 `api.openai.com` 与 `api.siliconflow.cn`。追加域名用 `ALLOWED_API_BASE_HOSTS=api.example.com,api.example.org`（以 `.` 开头表示后缀匹配）。本地模型需要 `http://127.0.0.1:11434` 时必须同时设 `ALLOW_HTTP_API_BASE_URL=1`，且只能指向回环地址。

**在 `.env` 里改了 `IMAGE_CONCURRENCY`、`TURNSTILE_ENABLED` 等配置，Docker 部署却不生效？**

`docker-compose.yml` 只透传了一部分变量。`IMAGE_CONCURRENCY`、`PDF_CONCURRENCY`、`IMAGE_COMPRESSION_RATIO`、`TURNSTILE_*`、`LOGIN_RATE_LIMIT_*`、`IP_ABUSE_*`、`WS_MAX_CONNECTIONS`、`API_TIMEOUT`、`API_REQUEST_TIMEOUT`、`FRONTEND_POLL_TIMEOUT`、`IMG_MAX_PIXELS`、`ALLOWED_API_BASE_HOSTS`、`ALLOW_HTTP_API_BASE_URL`、`DEBUG` 都需要在 `docker-compose.yml` 的 `environment` 段手动补一行，再 `docker compose up -d --force-recreate`。本地 `python main.py` 不受此限制。

**同一办公室 / NAT 出口下多个账号被自动封停？**

同 IP 多账号检测默认开启：窗口期内达到阈值且该 IP 下没有管理员时，相关账号会被批量禁用，检测每 5 分钟执行一次。把 `IP_ABUSE_ACCOUNTS_THRESHOLD` 调高、在后台关闭该检测，或让其中一个账号具备管理员身份，都会跳过封停。

**设置了 `PASSWORD` 后接口全部 404？**

`PASSWORD` 是路径前缀而非登录密码。设 `PASSWORD=abc` 后业务接口变成 `/abc/api/...`、`/abc/process/image`、`/abc/ws`；`/login`、`/register`、`/admin`、`/healthz`、`/api/auth/login`、`/api/auth/register`、`/api/user-agreement/current`、`/api/registration/validate-token` 仍不带前缀。Compose 部署时该变量必填，留空会在插值阶段直接失败。

**反代到 HTTPS 后登录态丢失，或日志里的客户端 IP 全是代理地址？**

`SESSION_COOKIE_SECURE` 的代码缺省是 `true`，但 `.env.example` 与 `docker-compose.yml` 给的是 `false`。上 HTTPS 后必须改成 `true`；同时设置 `TRUST_PROXY_HEADERS=true` 并由代理传递 `X-Forwarded-For`，否则登录限速与 IP 检测看到的是代理地址。注意程序只取 `X-Forwarded-For` 的**最右**一跳，该实现仅支持**单层可信代理**：多级代理时最右一跳是最后一级代理地址，需让最外层代理覆盖写入（而非追加）该头。

**离线 / 内网环境页面样式错乱或公式不渲染？**

Tailwind 已内置在 `/static/vendor/tailwindcss-3.4.16.min.js`，不依赖外网；`marked`、`DOMPurify`、KaTeX、`github-markdown-css` 仍从 jsDelivr 加载。完全离线部署需要把这些资源下载到 `static/` 并改写模板里的引用。

### 贡献与许可

**开发与测试**

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest -q
```

`requirements.txt` 是生产依赖，`requirements-dev.txt` 只含 `pytest` / `pytest-asyncio` / `httpx`，不要装进生产镜像。提交前建议全部跑一遍：

```bash
python -m pytest -q
python -m compileall -q main.py core models tests
ruff check .
pip-audit -r requirements.txt
```

当前快照在本机实跑 `pytest -q` 为 `151 passed`；`pip-audit` 依赖联网漏洞库，以本地输出为准。

**贡献流程**

先用 [Bug 反馈](.github/ISSUE_TEMPLATE/bug_report.yml) 或 [功能建议](.github/ISSUE_TEMPLATE/feature_request.yml) 模板说明问题，再从 `main` 切 `fix/…`、`feat/…` 分支，PR 描述按 [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) 填写。贴日志或截图前请删掉 `PASSWORD`、模型 Key、会话 Cookie、上传原件与识别结果。参与讨论即视为同意 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)；安全问题按 [SECURITY.md](SECURITY.md) 私下上报。

**许可**

以 [GPL-3.0](LICENSE) 发布，基于 [gua12345/web_oai_ocr](https://github.com/gua12345/web_oai_ocr) 二次开发。使用时请遵守所在地区法律法规、GPL-3.0 条款以及所接入模型服务商的使用条款。

<a id="english"></a>

## English

### What it is

A self-hosted web OCR service. Upload images or PDFs, and a vision-capable OpenAI-compatible model turns them into structured Markdown while you watch progress page by page. Files never leave your own infrastructure except for the request sent to the model endpoint you configure.

It is aimed at people and small teams who need to convert receipts, papers and reports in bulk but do not want to hand documents to a hosted SaaS. Compared with a one-off API script, it adds the operational shell: dual worker pools, page-based quotas, sessions, live progress, restart recovery, an admin console, and HTTP/WebSocket endpoints you can integrate with.

### Highlights

- **Dual worker pools** — separate pools for image and PDF tasks, sized from `IMAGE_CONCURRENCY` / `PDF_CONCURRENCY` (default 2 each), allowed to scale to twice the configured value with a hard cap of 32.
- **Atomic page quota** — reservation and deduction happen in one conditional `UPDATE` (`total_pages - used_pages >= ?`), so concurrent submissions cannot overspend; unused pages are refunded when a submission fails or a task cannot be resumed.
- **Live progress** — subscribe to a task over `/ws` with `subscribe_task`; HTTP polling stays in place as a fallback.
- **Restart recovery** — unfinished tasks are restored from SQLite and the checkpoint directory on startup; unrecoverable ones are marked failed and their unprocessed pages refunded.
- **Accounts and quotas** — registration, login, logout, sessions, redemption codes, registration tokens, user agreement, announcements and broadcast banner. The first registered account becomes an administrator.
- **Admin console** — users and quotas, redemption codes, registration tokens, task list with forced cancellation, system resource and error-rate views, plus runtime edits for concurrency and timeouts.
- **Markdown-oriented output** — a fixed system prompt asks for headings, lists, tables and LaTeX math, and stray code fences around the answer are stripped.
- **Single-image deployment** — one Dockerfile (non-root, UID 10001, built-in healthcheck) plus `docker-compose.yml`; state lives in `data/` on the host.
- **Guardrails** — login rate limiting, same-IP account detection, optional Cloudflare Turnstile, origin checks, baseline security headers, an upstream host allowlist, and sanitized error responses.

### How it works

```mermaid
flowchart TD
    U["Browser / HTTP API"] --> R["FastAPI routes"]
    R --> A{"Session check ocr_session"}
    A -- "anonymous" --> L["302 to /login"]
    A -- "authenticated" --> Q["Atomic quota reservation"]
    Q --> T["Task enqueue"]
    T --> I["Image worker pool"]
    T --> P["PDF worker pool"]
    P --> X["PyMuPDF page rendering"]
    X --> G["Page-level concurrency"]
    I --> G
    G --> M["OpenAI-compatible vision API"]
    M --> D[("SQLite")]
    G --> D
    D --> W["WebSocket progress push"]
    W --> U
    D --> E["Export md / txt / json"]
```

1. Each request passes the session check, then reserves quota for the pages it will process; insufficient quota returns 403. Image tasks reserve before touching the disk, while PDFs must be inspected for a page count first, so they are written to a temp file that gets cleaned up when the reservation fails.
2. Uploads are streamed to a temp file in 1 MiB chunks and aborted with cleanup as soon as the size limit is crossed.
3. Image tasks go straight to the image queue. A PDF is inspected for its page count first, then queued and rendered page by page inside the worker.
4. Page-level concurrency is bounded by `CONCURRENCY` and `BATCH_SIZE`; every page becomes one `POST {API_BASE_URL}/v1/chat/completions` call.
5. Results land in `tasks` / `page_results` and are pushed to subscribed WebSocket clients.
6. Completed tasks can be exported; cancelled or unrecoverable tasks refund quota for the pages that were never processed.

### Quick start

#### Docker Compose (recommended)

```bash
git clone https://github.com/Qianxia666/ocr.git
cd ocr
cp .env.example .env
# edit .env: set OPENAI_API_KEY, MODEL and PASSWORD
```

```bash
# Linux only: the container runs as UID 10001, so align ownership first
mkdir -p data && sudo chown -R 10001:10001 data

docker compose up -d --build
docker compose ps
```

`PASSWORD` is mandatory under Compose: `docker-compose.yml` uses `${PASSWORD:?...}`, so an empty value fails during interpolation with `PASSWORD must be set in .env or shell environment`. There is no fallback default.

#### Run locally

Python 3.11 or newer (the code uses `datetime.UTC`; CI covers 3.11 and 3.12, the image is based on 3.12).

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python main.py                     # binds 0.0.0.0:54188
python main.py --port 8000         # different port
```

A `.env` file is not required for a local run: without it `PASSWORD` is an empty string, the app starts normally and the workbench is served at `/`. A missing API key only breaks OCR calls, not startup or health checks.

#### Verify

```bash
curl -fsS http://localhost:54188/healthz
# {"status":"healthy","timestamp":"..."}
```

`/healthz` and `/health` need no authentication. They probe the task manager and the SQLite connection, returning 503 with `{"status":"unhealthy","reason":"..."}` when something is wrong.

### Configuration

Everything is environment-driven; `.env` is loaded by `python-dotenv` at startup. Defaults below are read from `main.py`, `core/runtime_settings.py`, `core/auth.py` and `core/url_security.py`.

**Service basics**

| Variable | Default | Notes |
| --- | --- | --- |
| `API_BASE_URL` | `https://api.openai.com` | API root, **without** `/v1`; the app appends `/v1/chat/completions` |
| `OPENAI_API_KEY` | empty | Upstream key; OCR calls fail without it |
| `MODEL` | `gpt-4o` | Must accept image input |
| `PASSWORD` | empty | URL path prefix, not a login password; required by Compose |
| `PORT` | `54188` | Listen port, overridable with `--port` |
| `HOST_PORT` | `54188` | Host port published by Compose |
| `TITLE` | `智能图文识别服务` | Page title |
| `FAVICON_URL` | `/static/favicon.ico` | Site icon |
| `BACK_URL` | empty | Target of the workbench "back" button; empty means derive the API prefix from the current path |
| `CORS_ORIGINS` | empty (`*`) | Comma-separated origins; credentials are disabled when `*` is present |
| `DATABASE_PATH` | `data/tasks.db` | SQLite file; fixed to `/app/data/tasks.db` under Compose |
| `RECOVERY_DB_PATH` | `data/recovery.db` | Recovery store; `/app/data/recovery.db` under Compose |
| `CHECKPOINT_DIR` | `data/checkpoints` | Checkpoint directory; `/app/data/checkpoints` under Compose |

**OCR, concurrency and limits**

| Variable | Default | Notes |
| --- | --- | --- |
| `CONCURRENCY` | `5` | Page-level concurrency inside a single task |
| `IMAGE_CONCURRENCY` | `2` | Initial image pool size (not passed through by Compose) |
| `PDF_CONCURRENCY` | `2` | Initial PDF pool size (not passed through by Compose) |
| `MAX_RETRIES` | `5` | Attempts per page |
| `PDF_DPI` | `200` | Render DPI, higher is sharper and slower (minimum 72) |
| `BATCH_SIZE` | `8` | Pages per batch |
| `IMAGE_COMPRESSION_RATIO` | `0.2` | Target output/original byte ratio (0.1–1.0, 1.0 disables compression); `.env.example` ships `0.5` (not passed through by Compose) |
| `MAX_IMAGE_SIZE_MB` | `50` | Image size limit |
| `MAX_PDF_SIZE_MB` | `200` | PDF size limit |
| `MAX_PDF_PAGES` | `500` | PDF page limit |
| `API_TIMEOUT` | `300` | OCR timeout in seconds (not passed through by Compose) |
| `API_REQUEST_TIMEOUT` | `300` | Per-request timeout in seconds (not passed through by Compose) |
| `FRONTEND_POLL_TIMEOUT` | `300` | Frontend polling timeout in seconds (not passed through by Compose) |

**Security, rate limiting and networking**

| Variable | Default | Notes |
| --- | --- | --- |
| `SESSION_COOKIE_SECURE` | `true` in code; `false` in `.env.example` and Compose | `Secure` flag on the session cookie; must be `true` behind HTTPS |
| `TRUST_PROXY_HEADERS` | `false` | Trust proxy headers; only the **rightmost** `X-Forwarded-For` hop is used, then `X-Real-IP`. Supports a **single** trusted proxy hop only; with multi-hop proxies the outermost proxy must overwrite (not append) the header. |
| `TURNSTILE_ENABLED` | `false` | Cloudflare Turnstile on login and registration |
| `TURNSTILE_SITE_KEY` | empty | Required when enabled |
| `TURNSTILE_SECRET_KEY` | empty | Required when enabled; missing secret makes verification always fail |
| `LOGIN_RATE_LIMIT_ENABLED` | `true` | In-process sliding window, counted per client IP |
| `LOGIN_RATE_LIMIT_MAX` | `10` | Attempts per window before 429 + `Retry-After` |
| `LOGIN_RATE_LIMIT_WINDOW` | `60` | Window length in seconds |
| `IP_ABUSE_DETECTION_ENABLED` | `false` | Same-IP multi-account detection (off by default to avoid NAT/shared-egress false positives) |
| `IP_ABUSE_ACCOUNTS_THRESHOLD` | `3` | Distinct accounts per IP before action |
| `IP_ABUSE_DAYS_WINDOW` | `7` | Lookback window in days |
| `WS_MAX_CONNECTIONS` | `500` | WebSocket connection cap, excess closed with `1013` |
| `IMG_MAX_PIXELS` | `50000000` | Pre-decode pixel cap, decompression-bomb guard (not passed through by Compose) |
| `ALLOWED_API_BASE_HOSTS` | empty | Extra upstream hosts for `API_BASE_URL`, comma-separated; a leading `.` means suffix match (not passed through by Compose) |
| `ALLOW_HTTP_API_BASE_URL` | empty | Set to `1` to allow `http://` upstreams, loopback targets only |
| `DEBUG` | empty | Truthy value exposes the `/test-login` page; otherwise 404 |
| `OCR_ALLOW_ORIGIN_CHECK_DISABLED` | empty | Isolated tests only: disables the origin check (legacy name `DISABLE_ORIGIN_CHECK`) |

The upstream allowlist starts as `api.openai.com` and `api.siliconflow.cn`. Any other provider must be added through `ALLOWED_API_BASE_HOSTS`, otherwise OCR fails outright.

### Usage

**First login**

1. Open `http://localhost:54188`. Anonymous visitors see a landing page; `/login` and `/register` are the auth pages.
2. The first account created becomes an administrator and receives 1,000,000 pages of quota.
3. Every later account starts with **0 pages** and needs an admin adjustment or a redemption code.
4. Registration is open by default (`system_settings.registration_enabled = true`). Turn it off under system settings and new users must present a registration token, which supports an expiry and a maximum number of uses.

**The `PASSWORD` prefix**

`PASSWORD` is a URL path prefix, never a login credential. With `PASSWORD=myocr`:

| Path | Behaviour |
| --- | --- |
| `/` | Landing page when anonymous; 302 to `/myocr` once signed in |
| `/login`, `/register` | Never prefixed |
| `/admin` and its subpages | Reachable without a prefix (the prefixed variants also exist) |
| `/myocr` | Workbench |
| `/myocr/api/...`, `/myocr/ws` | Business endpoints and the socket need the prefix, except `/api/auth/login`, `/api/auth/register`, `/api/user-agreement/current` and `/api/registration/validate-token` |

**Turnstile**

When enabled, login and registration must include `turnstile_token`. The admin toggle is an in-memory override that resets to `TURNSTILE_ENABLED` on restart, and the site/secret keys must already be present; flipping the switch without keys makes every verification fail with a configuration error.

**Same-IP detection**

A background job runs every five minutes. If one IP has at least the threshold number of distinct accounts inside the window and none of them is an administrator, all of those accounts are disabled. Accounts only count once they have submitted tasks.

### API

Paths below omit the `PASSWORD` prefix (with `PASSWORD=/abc` the real path is `/abc/api/...`). The generated OpenAPI documentation is at `/docs`.

**Public endpoints (never prefixed)**

| Method | Path | Auth | Notes |
| --- | --- | --- | --- |
| `GET` | `/healthz`, `/health` | none | Health probe covering the task manager and SQLite |
| `GET` | `/` | none | Landing page; 302 when signed in and `PASSWORD` is set |
| `GET` | `/login`, `/register` | none | Auth pages (`?token=` pre-fills a registration token) |
| `POST` | `/api/auth/login` | none | Sets the `ocr_session` cookie |
| `POST` | `/api/auth/register` | none | Requires `token` when open registration is off |
| `GET` | `/api/user-agreement/current` | none | Active user agreement |
| `GET` | `/api/registration/validate-token` | none | Validate a registration token |
| `GET` | `/docs` | none | OpenAPI UI |

**Tasks and account (prefixed)**

| Method | Path | Auth | Notes |
| --- | --- | --- | --- |
| `POST` | `/process/image` | user | Form field `file`, reserves 1 page; this is what the workbench calls |
| `POST` | `/process/pdf` | user | Form field `file`, page count reserved after inspection |
| `POST` | `/api/tasks/image` | user | Same logic as `/process/image` |
| `POST` | `/api/tasks/pdf` | user | Same logic as `/process/pdf` |
| `POST` | `/api/async/image` | user | Async submit, response lists follow-up endpoints |
| `POST` | `/api/async/pdf` | user | Async submit, returns page count and estimate |
| `POST` | `/api/async/batch` | user | Field name `files`, at most 20 files |
| `POST` | `/api/tasks/batch/status` | user | JSON `{"task_ids": [...]}`, at most 50 |
| `GET` | `/api/tasks` | user | Own tasks; `status`, `limit`, `offset` |
| `GET` | `/api/tasks/{task_id}` | owner or admin | Task info |
| `GET` | `/api/tasks/{task_id}/result` | owner or admin | Recognized content |
| `GET` | `/api/tasks/{task_id}/progress` | owner or admin | Progress detail |
| `GET` | `/api/tasks/{task_id}/batches` | owner or admin | Batch breakdown |
| `GET` | `/api/tasks/{task_id}/pages` | owner or admin | All page results with statistics |
| `GET` | `/api/tasks/{task_id}/pages/{n}` | owner or admin | Single page |
| `GET` | `/api/tasks/{task_id}/export` | owner or admin | `format` is `json`, `txt` or `md`; `completed` tasks only |
| `GET` | `/api/user/current`, `/api/user/quota`, `/api/user/history` | user | Profile, quota, redemption history |
| `POST` | `/api/user/redeem` | user | JSON `{"code": "..."}` |
| `POST` | `/api/auth/logout` | user | Clears the cookie and invalidates the session |
| `GET` | `/api/frontend/config` | none | Timeouts and size limits used by the UI |
| `GET` | `/api/announcement/config`, `/api/broadcast/config` | none | Announcement and banner config |
| `WS` | `/ws` | user (checked before accept) | Progress push |

Task endpoints return 404 for non-owners rather than 403.

**Admin endpoints (prefixed, administrator required)**

| Method | Path | Notes |
| --- | --- | --- |
| `GET` | `/api/admin/stats` | Users, admins, pages granted/used, code counts |
| `GET` | `/api/admin/users/list` | `search` matches username or UUID |
| `POST` | `/api/admin/users/{user_id}/quota` | JSON with `action` (`set` or `add`) plus `pages` |
| `POST` | `/api/admin/users/{user_id}/disable`, `/enable` | Cannot disable yourself |
| `POST` | `/api/admin/codes/generate` | Supports `batch_count` up to 100 |
| `GET` | `/api/admin/codes/list`, `/api/admin/codes/history` | Codes and redemption log |
| `POST` | `/api/admin/codes/{code}/deactivate`, `/activate` | Toggle a code |
| `POST` | `/api/admin/registration-tokens/create` | Returns ready-to-share registration URLs |
| `GET` | `/api/admin/registration-tokens/list`, `/history` | Tokens and usage history |
| `POST` | `/api/admin/registration-tokens/{token}/toggle` | Enable or disable a token |
| `DELETE` | `/api/admin/registration-tokens/{token}` | Delete a token |
| `GET` `POST` | `/api/admin/settings/registration` | Registration switch, persisted in the database |
| `GET` `POST` | `/api/admin/settings/turnstile` | Turnstile switch, runtime only |
| `GET` `POST` | `/api/admin/settings/turnstile/config` | Site and secret keys at runtime |
| `POST` | `/api/admin/settings/turnstile/config/reset` | Restore ENV values |
| `GET` `POST` | `/api/admin/settings/api-config` | Upstream URL, key and model; key is masked |
| `POST` | `/api/admin/settings/api-config/reset` | Restore ENV values |
| `GET` `POST` | `/api/admin/settings/ip-abuse` | Detection switch, threshold, window |
| `GET` `POST` | `/api/admin/settings/config` | Concurrency, timeouts, size limits (memory only) |
| `POST` | `/api/admin/settings/broadcast`, `/announcement` | Banner and announcement |
| `GET` `POST` | `/api/admin/settings/user-agreement` | User agreement |
| `GET` | `/api/admin/tasks/list`, `/api/admin/tasks/stats` | All tasks and statistics |
| `POST` | `/api/admin/tasks/{task_id}/cancel` | Force-cancel a task |
| `GET` | `/api/admin/tasks/{task_id}/content` | Per-page content for support |
| `GET` | `/api/system/health`, `/metrics`, `/recovery`, `/stats` | Health, metrics, recovery and error stats, task system snapshot |

Example (assumes `PASSWORD=abc` and Turnstile disabled):

```bash
HOST=http://localhost:54188
PREFIX=/abc

curl -c cookies.txt -X POST "$HOST/api/auth/login" \
  -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"your-password"}'

curl -b cookies.txt -X POST "$HOST$PREFIX/process/image" -F "file=@page.png"
curl -b cookies.txt "$HOST$PREFIX/api/tasks/<task_id>"
curl -b cookies.txt -OJ "$HOST$PREFIX/api/tasks/<task_id>/export?format=md"
```

**WebSocket messages**

```json
{"type": "subscribe_task", "task_id": "<task_id>"}
{"type": "unsubscribe_task", "task_id": "<task_id>"}
{"type": "ping"}
```

Responses include `task_subscribed`, `task_status_response` and `pong`, plus proactive pushes on progress changes. Messages are capped at 64 KiB (closed with `1009`) and at 120 messages per 10 seconds (closed with `1008`).

### Security model

Everything below exists in the code as shipped. The project has not been audited by a third party.

- **Sessions** — cookie `ocr_session`, `HttpOnly` + `SameSite=Lax`, 7-day lifetime; only a SHA-256 digest of the token is stored. The `Secure` flag follows `SESSION_COOKIE_SECURE`, which defaults to `true` in code.
- **Password storage** — bcrypt by default; passwords longer than 72 bytes are SHA-256 pre-hashed first; scrypt is used when bcrypt is unavailable.
- **Quota concurrency** — reservation is a single conditional `UPDATE`, so there is no read-then-write race.
- **Uploads** — streamed to disk in 1 MiB chunks, aborted and cleaned up when oversized, empty files rejected, and decoded pixels capped by `IMG_MAX_PIXELS`.
- **Origin checks** — `POST/PUT/PATCH/DELETE` requests must match `Origin` (falling back to `Referer`) against `Host`, otherwise 403. Exempt: requests without either header, explicitly listed `CORS_ORIGINS`, and the `OCR_ALLOW_ORIGIN_CHECK_DISABLED` switch.
- **Response headers** — `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `Permissions-Policy`, and a CSP limited to `frame-ancestors 'none'; base-uri 'self'` because templates rely on inline scripts.
- **Login rate limiting** — keyed on client IP plus username, returning 429 with `Retry-After`. Counters live in-process, so `MAX` is effectively multiplied by the worker count.
- **Upstream SSRF control** — `API_BASE_URL` must be `https`, carry no userinfo, match the host allowlist, and resolve only to public addresses; plain `http` requires `ALLOW_HTTP_API_BASE_URL=1` and a loopback target.
- **Error hygiene** — 500 responses carry a fixed message plus `X-Error-Code`; exception text stays in server logs, and batch endpoints only echo whitelisted 4xx messages.
- **WebSocket** — authentication happens before `accept()`; unauthenticated handshakes close with `4401`, capacity rejections with `1013`. Connections and subscriptions are bound to a user.
- **Frontend output** — rendered Markdown passes through `purifyHtml()` (DOMPurify allowlist) before reaching `innerHTML`; plain fields go through `escapeHtml()`, and a missing DOMPurify degrades to plain text.
- **Container** — runs as UID/GID 10001, with `/app/data` and `/app/tmp` at mode `700`.

Known limits: there is no per-request CSRF token (protection relies on `SameSite=Lax` plus the origin check), and `core/content_moderator.py` is not wired into the task pipeline yet.

### Project layout

<details>
<summary>Expand the tree</summary>

```text
.
├── main.py                       # app assembly, middleware, account/quota/admin APIs, entrypoint
├── core/
│   ├── routes/
│   │   ├── _common.py            # upload streaming, task guards, unified 500 path
│   │   ├── ui_websocket_routes.py# pages and /ws
│   │   ├── task_basic_routes.py  # submit and query tasks
│   │   ├── task_advanced_routes.py # batch, export, admin task APIs
│   │   └── system_routes.py      # /healthz and system metrics
│   ├── auth.py                   # sessions, registration, quota reservation
│   ├── password_hashing.py       # bcrypt / scrypt
│   ├── task_manager.py           # dual pool scheduling
│   ├── task_queue.py             # queue plus database recovery
│   ├── page_processor.py         # batching and page-level concurrency
│   ├── ocr_client.py             # upstream HTTP client
│   ├── ocr_policy.py             # prompts and timeout resolution
│   ├── image_utils.py            # pixel cap, compression, data URLs
│   ├── websocket_manager.py      # connections, subscriptions, pushes
│   ├── progress_tracker.py       # progress aggregation
│   ├── recovery_manager.py       # checkpoints and task recovery
│   ├── rate_limit.py             # login sliding window
│   ├── runtime_settings.py       # runtime config objects
│   ├── url_security.py           # upstream host allowlist
│   ├── public_errors.py          # outward-facing error text
│   ├── log_redaction.py          # log redaction
│   ├── content_moderator.py      # moderation, not yet wired in
│   ├── error_handler.py / timeout_manager.py / system_monitor.py
│   └── system_integration.py / aiosqlite_compat.py
├── models/
│   ├── database.py               # schema plus user/task/code/token/IP models
│   ├── user.py                   # users, sessions, quota
│   └── websocket_messages.py
├── templates/                    # landing / login / register / web / admin_*
├── static/                       # sanitize.js, toast.js, dialog.js, vendor/tailwindcss
├── tests/                        # pytest, temporary database, never writes data/
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── pytest.ini / ruff.toml
└── .github/workflows/ci.yml
```

</details>

### Troubleshooting

**OCR fails with "host not in allowlist" after switching providers.** `core/url_security.py` only allows `api.openai.com` and `api.siliconflow.cn` out of the box. Add yours with `ALLOWED_API_BASE_HOSTS=api.example.com,api.example.org` (a leading `.` means suffix match). A local model at `http://127.0.0.1:11434` additionally needs `ALLOW_HTTP_API_BASE_URL=1`, and only loopback targets are accepted.

**Changes to `IMAGE_CONCURRENCY`, `TURNSTILE_ENABLED` and friends are ignored under Docker.** `docker-compose.yml` only forwards a subset of variables. `IMAGE_CONCURRENCY`, `PDF_CONCURRENCY`, `IMAGE_COMPRESSION_RATIO`, `TURNSTILE_*`, `LOGIN_RATE_LIMIT_*`, `IP_ABUSE_*`, `WS_MAX_CONNECTIONS`, `API_TIMEOUT`, `API_REQUEST_TIMEOUT`, `FRONTEND_POLL_TIMEOUT`, `IMG_MAX_PIXELS`, `ALLOWED_API_BASE_HOSTS`, `ALLOW_HTTP_API_BASE_URL` and `DEBUG` each need a line in the `environment` block, followed by `docker compose up -d --force-recreate`. Running `python main.py` directly has no such limitation.

**Several accounts behind one office NAT get disabled automatically.** Same-IP detection is on by default: once an IP reaches the threshold with no administrator among its accounts, all of them are disabled, checked every five minutes. Raise `IP_ABUSE_ACCOUNTS_THRESHOLD`, switch the feature off, or make one of the accounts an administrator.

**Every endpoint 404s after setting `PASSWORD`.** It is a path prefix, not a password. With `PASSWORD=abc` the endpoints move to `/abc/api/...`, `/abc/process/image` and `/abc/ws`, while `/login`, `/register`, `/admin`, `/healthz`, `/api/auth/login`, `/api/auth/register`, `/api/user-agreement/current` and `/api/registration/validate-token` stay unprefixed. Under Compose the variable is mandatory and an empty value aborts startup.

**Sessions break after putting HTTPS in front, or logs show the proxy IP.** `SESSION_COOKIE_SECURE` defaults to `true` in code but ships as `false` in `.env.example` and `docker-compose.yml`. Set it to `true` behind HTTPS, and set `TRUST_PROXY_HEADERS=true` with the proxy forwarding `X-Forwarded-For`; only the rightmost hop is trusted, which assumes a **single** trusted proxy: with multi-hop proxies the outermost proxy must overwrite (not append) the header.

**Styling or math rendering breaks on an offline network.** Tailwind is bundled at `/static/vendor/tailwindcss-3.4.16.min.js`, but `marked`, `DOMPurify`, KaTeX and `github-markdown-css` still load from jsDelivr. Fully offline deployments need those files copied into `static/` with the template references rewritten.

### Contributing and license

**Develop and test**

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest -q
```

`requirements.txt` holds production dependencies; `requirements-dev.txt` only contains `pytest`, `pytest-asyncio` and `httpx` and should not go into the production image. Before opening a pull request:

```bash
python -m pytest -q
python -m compileall -q main.py core models tests
ruff check .
pip-audit -r requirements.txt
```

The current snapshot runs `pytest -q` at `151 passed` on the maintainer machine; `pip-audit` needs network access to a vulnerability database, so trust your own output.

**Workflow**

Open a [bug report](.github/ISSUE_TEMPLATE/bug_report.yml) or [feature request](.github/ISSUE_TEMPLATE/feature_request.yml) first, then branch off `main` as `fix/…` or `feat/…` and fill in [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md). Strip `PASSWORD`, model keys, session cookies, source documents and recognition output from pasted logs and screenshots. Participation is governed by [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md); report vulnerabilities privately per [SECURITY.md](SECURITY.md).

**License**

Released under [GPL-3.0](LICENSE), derived from [gua12345/web_oai_ocr](https://github.com/gua12345/web_oai_ocr). You are responsible for complying with local law, the GPL-3.0 terms, and the usage policies of whichever model provider you connect.

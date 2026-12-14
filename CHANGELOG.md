# 更新日志

本文件记录本项目的所有重要变更。

格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本 SemVer](https://semver.org/lang/zh-CN/)。

## [Unreleased]

### 安全修复

- 反向代理模式下 `get_client_ip()` 不再取 `X-Forwarded-For` 最左值（客户端可伪造），改为只信任最右一跳并校验 IP 格式，恢复登录限速与 IP 滥用检测有效性。
- 导出接口对 `task_id` 做文件名安全字符过滤并给 `Content-Disposition` 文件名加引号，修复头部畸形风险。
- 注册令牌不再明文写入日志，只记录可关联的前缀。
- Tailwind Play CDN 改为仓库内自托管（`static/vendor/tailwindcss-3.4.16.min.js`），消除无 SRI 第三方脚本的供应链风险。
- 修复 WebSocket 连接清理分支恒不可达的问题（改用 `actual_client_id is not None` 判断）。
- 统一 `SESSION_COOKIE_SECURE` 的文档与 compose 默认值为 `false`（对应本地 HTTP 快速上手），并明确启用 HTTPS 后必须改为 `true`。
- 移除无引用的调试页 `static/test.html`。

### 计划中

- 内容审核模块接入 OCR 识别流水线（当前仅提供模块、配置与日志表，尚未在任务处理中调用）。
- 管理后台「兑换码」页面接入统一 `sanitize.js` 消毒，消除剩余的未转义插值。

## [1.0.0] - 2026-12-11

首个可自托管的稳定版本。定位：上传图片 / PDF，调用 OpenAI 兼容多模态模型提取文字，
实时查看进度并导出 Markdown。

### 新增

- **OCR 任务队列**：`core/task_queue.py` + `core/task_manager.py` 提供异步任务队列，
  图片与 PDF 使用独立工作池（`IMAGE_CONCURRENCY` / `PDF_CONCURRENCY`），
  支持失败重试（`MAX_RETRIES`）、管理员取消任务、服务重启后从未完成任务恢复
  （`core/recovery_manager.py`，检查点目录 `CHECKPOINT_DIR`）。
- **WebSocket 进度推送**：`/ws`（配置 `PASSWORD` 时为 `/{PASSWORD}/ws`）支持
  `subscribe_task` 订阅指定任务，服务端推送 `task_subscribed`、`task_status_response`
  与进度变更事件；`ping` / `pong` 心跳；连接数上限由 `WS_MAX_CONNECTIONS` 控制（默认 500）。
- **用户与权限**：注册 / 登录 / 注销、Session 会话（数据库仅存 token 的 SHA-256 摘要，
  有效期 7 天）、按页配额、兑换码、注册令牌、用户协议；管理员后台支持用户列表、
  配额调整、启用 / 禁用、兑换码与注册令牌管理、任务监控与系统资源统计。
- **限流**：`core/rate_limit.py` 提供滑动窗口限流器，登录接口按 `客户端 IP`
  计数（不拼用户名，避免定向锁号；`LOGIN_RATE_LIMIT_ENABLED` / `LOGIN_RATE_LIMIT_MAX` / `LOGIN_RATE_LIMIT_WINDOW`，
  默认 10 次 / 60 秒），被拒时返回 `Retry-After` 建议值；另有同 IP 多账号检测
  （`IP_ABUSE_*`）与可选 Cloudflare Turnstile。
- **内容审核**：新增 `core/content_moderator.py`（审核配置、系统提示词、审核动作枚举、
  `ModerationFailedException`）与 `moderation_logs` 数据表，支持 `MODERATION_ENABLED`、
  `MODERATION_API_BASE_URL`、`MODERATION_API_KEY`、`MODERATION_MODEL` 配置。
- 识别能力：图片 OCR、PDF 逐页 OCR、API 批量上传（单次最多 20 个文件）。
- 结果输出：Markdown 文本、KaTeX 公式渲染、逐页查看、导出 JSON / TXT / Markdown。
- 部署：Docker / Docker Compose、健康检查、SQLite 持久化、运行参数在线调整
  （并发 / 超时 / 大小限制 / API 配置 / Turnstile）。

### 变更

- 上传改为按 1MB 分块流式落盘，累计超限立即中断并清理临时文件，不再整文件读入内存。
- 任务错误信息统一经 `core/public_errors.py` 净化后再返回给前端，管理员可见详情单独截断。
- 依赖升级：FastAPI `0.133.0`、python-multipart `0.0.31`、aiohttp `3.14.4`、
  Pillow `13.0.0`、PyMuPDF `1.26.7`、jinja2 `3.1.6`、python-dotenv `1.2.2`，
  用于修复已披露的 DoS / 解码溢出 / 模板逃逸类漏洞。

### 修复

- 修复运行时审查配置写入日志时明文带出 `api_key` 的问题（改为 `_redact_for_log` 脱敏）。
- 修复 WebSocket 错误事件把内部路径、密码、内网主机名透给任务属主的问题。
- 修复用户不存在时返回 500 并回显 `str(e)` 的问题，统一为 404。
- 修复管理后台「兑换码」页面引用 `escapeHtml` 却未加载 `sanitize.js` 导致的
  `ReferenceError` 与表格渲染失败。

### 安全

- Markdown / 富文本写入 `innerHTML` 前统一经 `/static/sanitize.js` 的 `purifyHtml()`
  （DOMPurify 白名单，放行 HTML + MathML，禁用 `<style>`）；DOMPurify 加载失败时降级为纯文本转义。
- WebSocket 在 `accept()` 之前完成会话校验，未登录以 `4401` 关闭，超出容量以 `1013` 关闭。
- 图片解码前按 `IMG_MAX_PIXELS`（默认 5000 万像素）拦截解压炸弹，非法配置回退默认值。
- 非安全方法（POST / PUT / PATCH / DELETE）增加 Origin / Referer 同源校验中间件，
  不一致返回 403；豁免无浏览器上下文的请求与 `CORS_ORIGINS` 白名单。
- Docker Compose 中 `PASSWORD` 使用 `${PASSWORD:?...}` 强制必填，容器以非 root 用户
  `appuser`（UID/GID 10001）运行。
- 本仓库**未经过第三方安全审计**；上述加固均为代码与配置层核对结果。

### 已知限制（Known Limitations）

- **未在 Windows 上实测**：README 中的 Windows 命令（PowerShell、`.venv\Scripts\activate`、
  Docker Desktop + WSL2）按官方文档编写，但本轮未在 Windows 机器上执行验证。
- **未做浏览器实测**：当前环境无浏览器 / 无头浏览器，前端页面（KaTeX 渲染、管理后台交互、
  WebSocket 断线重连、移动端布局）只有静态代码与接口层证据，没有真实浏览器走查与截图。
- **内容审核尚未接入流水线**：模块与数据表已就位，但 OCR 任务处理路径目前不调用审核，
  因此不能宣称「上传内容已被审核拦截」。
- **容器与编排未实测**：未实际 `docker build`，也未执行 `docker compose config`；
  镜像内非 root 权限、健康检查与卷挂载仅经代码核对。
- **反向代理场景未实测**：`TRUST_PROXY_HEADERS=true` 下的真实 IP 与 `X-Forwarded-Proto`
  行为、以及代理改写 `Host` 时同源校验的表现，均未在 Nginx / Caddy 后实测。
- **无 per-request CSRF token**：CSRF 防护依赖 `SameSite=Lax` 会话 Cookie + Origin 同源校验两层，
  `DISABLE_ORIGIN_CHECK=1` 或测试数据库路径会关闭第二层，生产环境必须保证二者不生效。
- **API 地址未限制私网**：`API_BASE_URL` 由管理员 / 环境变量控制，未做 scheme 与私网校验
  （为兼容本地 LLM 部署刻意保留），存在管理员侧的 SSRF 面。
- **兑换码页面消毒未统一**：`templates/admin_codes.html` 仍有未走统一 `purifyHtml()` 的插值，
  详见 `findings/P4_ui_ux.md`。
- 本项目为 GPL-3.0，基于 [gua12345/web_oai_ocr](https://github.com/gua12345/web_oai_ocr) 二次开发。

### 验证

- `cd <仓库根目录> && .venv/bin/python -m pytest -q` → `47 passed in 18.23s`
  （2026-12-11 实跑，Python 虚拟环境为本仓库 `.venv`）。
- 依赖审计：`pip-audit -r requirements.txt` 由 CI 的 `audit` job 执行，本地未重复跑。

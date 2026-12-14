# 安全策略

本项目是**单机 / 内网自托管**的 OCR Web 服务，不是多租户 SaaS。本文档描述当前代码
的真实行为与已知边界，**不构成合规声明或 SLA 承诺**。

> 事实说明：本仓库**未经过任何第三方安全审计**，也没有通过任何安全认证。
> 下文所有加固项均为代码与配置层核对、以及 pytest 回归验证的结果；
> 未实测的部分会明确标注「未验证」。

## 一、支持范围

| 版本 | 安全更新 |
| --- | --- |
| `1.x`（当前主线） | 接受漏洞报告并修复 |
| 更早的提交或 fork | 不单独维护，请先升级到最新主线 |

升级方式：`git pull && docker compose up -d --build`，升级前备份 `data/` 目录。
安全修复默认进入主线，不单独为旧版本回补补丁。

## 二、如何报告漏洞

**请不要在公开 Issue 中粘贴可复现的攻击细节、API Key、Cookie、数据库文件或内网地址。**

优先渠道：GitHub 私有漏洞报告（Private Vulnerability Reporting）
<https://github.com/Qianxia666/ocr/security/advisories/new>

若该入口不可用，可以开一个**不含细节**的 Issue，只说明「需要私下沟通安全问题」，
维护者会提供后续渠道。

请在报告中尽量包含：

- 受影响版本 / commit、部署方式（Docker 或裸机）、是否配置 `PASSWORD`；
- 复现步骤与最小请求（**去掉真实密钥与真实用户数据**）；
- 影响判断（信息泄露 / 越权 / 拒绝服务 / 注入）与你的利用前提。

处理预期：个人维护项目，尽力在 7 天内给出初步确认，修复时间取决于影响面；
不接受「先公开再修复」的施压式披露。修复发布后会在 `CHANGELOG.md` 的 Security 段落致谢
（除非你要求匿名）。

## 三、威胁面与当前防护

### 1. OCR API Key 的配置与传输

- 密钥来源：`.env` 中的 `OPENAI_API_KEY`；内容审核可独立配置 `MODERATION_API_KEY`，
  未配置时回退到 `OPENAI_API_KEY`。
- 管理后台「系统设置 → API 配置」只回显**掩码值**（`_mask_secret`，仅保留末 4 位），
  提交日志中密钥被替换为 `***`，接口不会返回明文。
- 在线修改的 API 配置**只作用于当前进程内存**，重启后回退到 `.env`，不会明文落库。
- 出站调用使用 `Authorization: Bearer <key>` 访问 `API_BASE_URL`；**必须**让
  `API_BASE_URL` 走 HTTPS，否则密钥在链路上明文传输（代码不做强制校验）。
- 日志脱敏：运行时配置变更日志经 `_redact_for_log()` 处理；任务错误信息经
  `core/public_errors.py` 净化，不会把上游 `detail` 原样回给用户。
- 轮换建议：一旦怀疑泄露，立即在服务商侧吊销并重建 Key，同时更新 `.env` 后重启；
  不要只改管理后台的运行时值（重启即失效，且旧 Key 仍然有效）。

### 2. 上传图片 / PDF 的处理与大小限制

| 限制 | 默认值 | 配置项 |
| --- | --- | --- |
| 单张图片大小 | 50 MB | `MAX_IMAGE_SIZE_MB` |
| 单个 PDF 大小 | 200 MB | `MAX_PDF_SIZE_MB` |
| PDF 页数 | 500 页 | `MAX_PDF_PAGES` |
| 图片像素上限 | 5000 万像素 | `IMG_MAX_PIXELS`（非法值回退默认） |
| 批量上传 | 单次最多 20 个文件 | 接口内置 |

- 上传按 **1MB 分块**流式写入临时文件，累计超限立即中断并清理，不会整文件读入内存
  （`core/routes/task_basic_routes.py`）。
- 图片在解码前先按像素数拦截解压炸弹（`core/image_utils.py`），避免小体积文件解出巨大位图。
- PDF 由 PyMuPDF 渲染为图片后逐页识别，渲染 DPI 由 `PDF_DPI` 控制（默认 200）。
- **残余风险**：文件类型目前以扩展名 / 内容嗅探为准，未做完整魔数白名单；
  恶意构造的图片 / PDF 解析漏洞依赖 Pillow / PyMuPDF 上游修复，
  请保持依赖为 `requirements.txt` 中的锁定版本并关注安全公告。
- **建议**：生产环境把 `data/` 与临时目录放在独立分区，并设置磁盘配额，防止大量上传打满磁盘。

### 3. WebSocket 鉴权与跨站握手

- 路径：`/ws`（配置 `PASSWORD` 时为 `/{PASSWORD}/ws`）。
- 握手在 `accept()` **之前**完成会话校验：未登录以关闭码 `4401` 拒绝，
  超出 `WS_MAX_CONNECTIONS`（默认 500）以 `1013` 拒绝
  （`core/routes/ui_websocket_routes.py`）。
- 订阅消息只允许查询**当前用户自己**的任务，任务属主校验在服务端完成；
  跨用户订阅返回错误事件而不是任务内容。
- 错误事件只返回净化后的信息，不透出服务器内部路径、内网主机名或口令。
- **残余风险（重要）**：WebSocket 握手是 GET 请求，不受 `POST/PUT/PATCH/DELETE`
  的 Origin 同源校验中间件覆盖；防护依赖会话 Cookie 的 `SameSite=Lax` +
  服务端会话校验。若你把 `CORS_ORIGINS` 设为 `*` 或关闭 `SameSite`，
  跨站 WebSocket 劫持风险会上升。当前**没有** per-connection CSRF token。
- **建议**：公网部署时启用 HTTPS 并设置 `SESSION_COOKIE_SECURE=true`；
  反向代理层限制 `/ws` 的来源域名。

### 4. 限流与刷接口

- 登录接口：滑动窗口限流，按「客户端 IP」计数（不拼用户名，避免攻击者用受害者用户名刷满额度定向锁号），默认 **10 次 / 60 秒**
  （`LOGIN_RATE_LIMIT_ENABLED` / `LOGIN_RATE_LIMIT_MAX` / `LOGIN_RATE_LIMIT_WINDOW`），
  被拒返回 `Retry-After`，且被拒的尝试不续期窗口，避免永久封禁。
- 注册防滥用：同 IP 多账号检测（`IP_ABUSE_DETECTION_ENABLED`，默认 3 个账户 / 7 天窗口），
  可叠加 Cloudflare Turnstile（`TURNSTILE_ENABLED`）。
- 配额：OCR 按页计费，新用户默认 0 页，需管理员调整或兑换码充值；
  失败任务按未处理页数退还配额。
- 反向代理：仅当 `TRUST_PROXY_HEADERS=true` 时解析 `X-Forwarded-For`，并只采信**最右一跳**且校验 IP 格式（左侧内容客户端可伪造）。请确认代理把真实地址追加到末尾。
- **残余风险**：限流计数在**单进程内存**中，多 worker / 多副本部署时各进程独立计数，
  实际阈值会被放大；服务重启后计数清零。需要严格限流时请在反向代理层再加一层
  （如 Nginx `limit_req`），或改用共享存储的限流实现。
- **残余风险**：任务提交接口本身没有独立的提交频率限制，主要靠登录态 + 配额约束；
  持有有效账号的攻击者仍可快速消耗配额（影响自身配额，不直接影响他人）。

### 5. 错误体不泄露内部信息

- 面向用户的任务错误统一为固定文案（`DEFAULT_TASK_ERROR_MESSAGE`），
  内部异常写日志，不进响应体（`core/public_errors.py`）。
- 管理员可见的错误详情单独截断（默认 300 字符），且需管理员会话。
- 用户不存在返回 404 而非 500，不区分「用户不存在」与「密码错误」之外的内部状态。
- **残余风险**：上游模型服务返回的 `detail` 仍会进入服务端日志（不出口），
  若日志被低权限读取，可能看到服务商侧的报错文本；请限制日志文件权限。

## 四、部署加固清单

- [ ] 设置强随机 `PASSWORD`（URL 前缀，**不是**登录密码；Docker 部署下必填）。
- [ ] 全站 HTTPS，并设置 `SESSION_COOKIE_SECURE=true`。
- [ ] `CORS_ORIGINS` 只列必要来源，不要留空（留空等价 `*`）用于公网部署。
- [ ] 反向代理后部署时设置 `TRUST_PROXY_HEADERS=true`，且确保只有可信代理能连到本服务。
- [ ] 生产环境不得设置 `DISABLE_ORIGIN_CHECK=1`，也不得让 `DATABASE_PATH` 含 `ocr-tests-`
      （两者会关闭 Origin 同源校验，仅用于测试）。
- [ ] `data/` 目录权限最小化并定期备份；数据库内含用户、会话摘要与任务内容。
- [ ] 容器以非 root 用户 `appuser`（UID/GID 10001）运行，不要把宿主机目录以 root 可写方式挂入。
- [ ] 关注 `requirements.txt` 锁定版本的安全公告；CI 的 `audit` job 会跑 `pip-audit`。
- [ ] 不要把 `.env`、数据库、上传文件提交到 Git 或贴进 Issue。

## 五、已知未覆盖项（如实列出）

- 未实现 per-request CSRF token，CSRF 防护为 `SameSite=Lax` + Origin 同源校验两层。
- `API_BASE_URL` 未校验 scheme 与私网地址（为兼容本地 LLM 部署刻意保留），
  存在管理员侧 SSRF 面；不要把管理员权限交给不可信用户。
- 内容审核模块（`core/content_moderator.py`）与 `moderation_logs` 表已就位，
  但**当前未接入 OCR 识别流水线**，不能依赖它拦截违规上传内容。
- 管理后台「兑换码」页面仍有未走统一 `purifyHtml()` 的插值，
  详见 `findings/P4_ui_ux.md`。
- 未在 Windows、真实浏览器、真实反向代理与容器内做安全实测；
  相关结论仅为代码核对与 TestClient 回归。

# 贡献指南

感谢你愿意改进这个项目。本文件说明本地怎么跑起来、代码放在哪里、以及 PR 需要满足什么条件。

- 项目主页：<https://github.com/Qianxia666/ocr>
- 问题反馈：<https://github.com/Qianxia666/ocr/issues>
- 安全漏洞：**不要开公开 Issue**，请按 [SECURITY.md](SECURITY.md) 的渠道私下报告。

## 一、先决条件

| 项 | 要求 |
| --- | --- |
| Python | 3.10 及以上（CI 覆盖 3.11 / 3.12） |
| 依赖管理 | `pip` + `requirements.txt` / `requirements-dev.txt`，不使用 Poetry |
| 可选 | Docker / Docker Compose，仅部署或验证镜像时需要 |
| 模型 | 一个 OpenAI 兼容的多模态模型 API Key（仅端到端手测时需要） |

## 二、本地开发

```bash
git clone https://github.com/Qianxia666/ocr.git
cd ocr
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt -r requirements-dev.txt
```

`requirements.txt` 是生产运行依赖；`requirements-dev.txt` 只含 `pytest`、`pytest-asyncio`、`httpx`，
**不要**把它们装进生产镜像。

启动开发服务（需要先在 `.env` 填好 `OPENAI_API_KEY` 与 `MODEL`）：

```bash
python -m uvicorn main:app --reload --port 54188
```

## 三、测试（提交前必须跑）

```bash
cd <仓库根目录> && .venv/bin/python -m pytest -q
```

2026-12-11 在本仓库实跑结果：

```text
...............................................                          [100%]
47 passed in 18.23s
```

补充约定：

- 测试使用临时 SQLite 数据库，不会写入 `data/`；不要在测试里依赖真实 API Key。
- 改动语法面较广时，额外跑一次 `python -m compileall -q main.py core models tests`。
- 依赖有变动时跑 `pip-audit -r requirements.txt`，CI 的 `audit` job 也会跑。
- 只跑单个文件：`.venv/bin/python -m pytest tests/test_http_api.py -q`。

## 四、代码风格

- 遵循 PEP 8，4 空格缩进，行宽以 100 列为参考，不强制自动格式化工具。
- 函数与模块写中文 docstring，说明「做什么」和边界条件；复杂分支写行内注释。
- 公共函数加类型标注（`Optional[str]`、`Dict[str, Any]` 等），与现有代码保持一致。
- 异常不要裸 `except:`；面向用户的错误信息必须经 `core/public_errors.py` 净化，
  内部细节只进日志。
- 日志里不得出现 API Key、Cookie、密码、上传文件的绝对路径。
- 前端模板改动遵循现有模式：动态文本走 `escapeHtml()`，富文本走 `purifyHtml()`，
  禁止把用户输入直接拼进 `innerHTML` 或 `onclick`。
- 新增依赖必须同时更新 `requirements.txt` 或 `requirements-dev.txt`，并写清锁定原因。

## 五、新增模块放置规则

| 你要做的事 | 放哪里 |
| --- | --- |
| 通用业务逻辑（OCR 客户端、队列、审核、限流、图像处理） | `core/` 下新建模块，如 `core/foo.py` |
| HTTP / WebSocket 路由 | `core/routes/`，并在 `main.py` 的注册处挂载 |
| 页面与前端交互 | `templates/*.html`，静态资源放 `static/` |
| 数据表与查询 | `models/`，建表语句集中在 `models/database.py` |
| 测试 | `tests/test_*.py`，公共 fixture 放 `tests/conftest.py` |

约束：

- 不在 `main.py` 里继续堆业务逻辑，`main.py` 只保留应用生命周期、认证与管理 API 装配。
- 新模块不得绕过已有的错误净化、鉴权与限流边界。
- 一次 PR 只解决一件事；格式化、重命名与功能改动不要混在同一个 PR。

## 六、提交信息

使用 Conventional Commits 前缀，中文正文即可：

```text
feat: 支持 PDF 指定页码范围
fix: 修复 WS 错误事件泄露内部路径
docs: 补充 SECURITY.md 威胁面
security: 限制上传临时文件清理时机
test: 覆盖登录限流 429 分支
```

## 七、PR 要求

1. **CI 必须全绿**：`test`（Python 3.11 / 3.12）与 `audit` 两个 job 都通过。
2. **行为变更必须带测试**：新增接口、修复缺陷、改变鉴权 / 限流 / 错误体行为，都要有可回归的用例。
3. **不提交敏感文件**：`.env`、`data/`、`.venv/`、`__pycache__/`、真实 API Key 一律不入库。
4. **PR 描述**写清：动机、改动点、影响面（接口 / 配置 / 数据库 / 前端）、验证命令与输出。
5. **前端改动**附截图或说明为什么无法截图（本项目当前无浏览器自动化）。
6. **破坏性变更**必须在 PR 描述中标注 `BREAKING CHANGE`，并同步更新 `CHANGELOG.md`。
7. 关联 Issue 用 `Fixes #123`；未讨论过的大改动请先开 Issue 对齐范围。
8. 不要 `force push` 覆盖他人分支，不要 `reset --hard` 动公共分支。

## 八、许可

本项目以 **GPL-3.0** 发布，基于 [gua12345/web_oai_ocr](https://github.com/gua12345/web_oai_ocr) 二次开发。
提交 PR 即表示你同意以 GPL-3.0 授权你的贡献，并确认你有权提交这些代码。
若引入第三方代码，请在 PR 描述中注明来源与许可证，确保与 GPL-3.0 兼容。

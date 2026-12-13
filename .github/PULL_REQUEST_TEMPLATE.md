## 变更说明

<!-- 一段话讲清这次改了什么。涉及多个文件时，用 3–5 条列点。 -->

**问题现象**

<!-- 改之前会发生什么，用户看到的是什么。 -->

**原因**

<!-- 为什么会出现这个问题，指到具体的函数/路由/任务状态迁移。 -->

**改法**

<!-- 关键改动与取舍；如果动到了鉴权、配额扣减、任务状态机或数据库结构，单独说明。 -->

## 关联 Issue

Closes #

## 测试情况

<!-- 贴真实命令与真实输出，不要写「已测试」。 -->

```text
$ .venv/bin/python -m pytest -q
47 passed in 18.23s
```

## 检查清单

- [ ] `python -m pytest -q` 全部通过，输出已贴在上方
- [ ] `python -m compileall -q main.py core models tests` 通过
- [ ] `ruff check .` 无告警（口径见 `ruff.toml`）
- [ ] `pip-audit -r requirements.txt` 没有新增已知漏洞
- [ ] 改了异步任务状态机时，附上了「提交 → 进度 → 完成 / 失败重试 → 重启恢复」的手测步骤与结果
- [ ] 改了接口响应或 `/ws` 消息字段时，同步更新了 `README.md` 的 HTTP API 与 WebSocket 章节
- [ ] 改了配置项时，同步更新了 `README.md` 的「配置说明」与 `.env.example`（只放变量名与示例值）
- [ ] 没有把 `requirements-dev.txt` 里的测试依赖装进生产镜像
- [ ] 没有提交 `.env`、`data/`、`__pycache__` 等本地文件
- [ ] 保留了 GPL-3.0 许可与上游 `gua12345/web_oai_ocr` 的来源/致谢说明（不修改 LICENSE）

## 补充说明

<!-- 兼容性影响、回滚方式、需要维护者手动做的事（例如轮换密钥、清理残留任务）写在这里。 -->

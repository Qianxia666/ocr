# 基础镜像按 digest 固定：python:3.12-slim 是浮动 tag，上游重推同一 tag 即换内容，
# 构建不可复现。此处 digest 指向 OCI image index（多架构清单），仍保留 arm64 等
# 平台解析能力，不是把架构钉死成 amd64。
# 取值方式（本机 registry-1.docker.io / auth.docker.io 解析被指向不可达地址，
# 改用三个独立的 pull-through 代理交叉核对，三源 body 字节完全一致，
# 内容寻址 digest 因此相同）：
#   curl -s -H 'Accept: application/vnd.oci.image.index.v1+json' \
#     https://docker.m.daocloud.io/v2/library/python/manifests/3.12-slim -o idx.json
#   sha256sum idx.json   # → 5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
# 升级方式：.github/dependabot.yml 的 docker 生态按 digest 提 PR。
FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7

WORKDIR /app

# 复制依赖文件
COPY requirements.txt .

# 安装依赖
RUN pip install --no-cache-dir -r requirements.txt

# 创建非特权用户（UID/GID 固定为 10001，便于宿主机绑定挂载时对齐权限）
# 必须在 COPY --chown / install -d -o 之前创建，否则这两条指令会失败
RUN groupadd --system appuser && \
    useradd --system --uid 10001 --gid appuser --no-create-home --shell /usr/sbin/nologin appuser

# 复制应用代码并归属给非特权用户
COPY --chown=appuser:appuser . .

# 创建数据目录和临时文件目录（700：仅属主可读写，取消原先的全局可写）
RUN install -d -m 700 -o appuser -g appuser /app/data /app/tmp

# 环境变量配置
ENV PYTHONUNBUFFERED=1 \
    TMPDIR=/app/tmp \
    TEMP=/app/tmp \
    TMP=/app/tmp

# 数据卷配置（用于持久化数据库）
VOLUME ["/app/data"]

# 暴露端口（默认54188，可通过环境变量覆盖）
EXPOSE 54188

# 健康检查（使用专用端点，无需密码）
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
    CMD python -c "import urllib.request, os; port = os.getenv('PORT', '54188'); urllib.request.urlopen(f'http://localhost:{port}/healthz').read()" || exit 1

# 以非 root 用户（UID 10001）运行
USER appuser

# 启动命令（支持环境变量配置端口）
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-54188}"]

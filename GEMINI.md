# Hetero DB Migrator (Rust) — 开发与架构规范 (`GEMINI.md`)

本仓库是原 Python `dws_pg_migrator_v5` 的全量 Rust 重构与异构数据库扩展版本。详细架构见 `docs/ARCHITECTURE_BLUEPRINT.md`。

## 核心架构不变量（零妥协）
1. **单文件、零外部依赖**：`web/` 通过 `rust-embed` 编译期嵌入，SQLite 通过 `rusqlite(bundled)` 静态链接，纯 Rust 密码学，无外网 CDN。
2. **严格环回与安全门禁**：
   - 本地 BFF 严格绑定 `127.0.0.1`；
   - 所有 `POST` 请求必须校验 `HttpOnly; SameSite=Strict` 会话 Cookie + HMAC-SHA256 `X-CSRF-Token`；
   - 凭据使用 `XChaCha20-Poly1305` AEAD 加密落盘，严禁 Base64/明文降级；
   - 连接支持 `PROD`/`UAT`/`DEV` 环境标签与 `readonly_lock`，写操作经过内核层 `WriteGuard` 硬拦截并记入 `audit_logs`。
3. **数据一致性与性能底线**：
   - 严禁全表 `SELECT COUNT(*)` 浏览表清单；
   - `is_resumed_job == true` 且存在已完成分片时，强制跳过 `TRUNCATE`/`DROP_CREATE`；
   - 索引备份执行 Merge-Union 落盘，严禁覆盖；
   - 保留四层自适应数据通道：同实例服务端直传（Tier 1）、同协议零解析 `COPY` 字节管道（Tier 2）、异构 `CanonicalBatch` 列式有界管道（Tier 3）与统一本地文件归档端点。
4. **前端安全铁律**：零构建原生 HTML5/CSS/ES6 Module，严禁使用 `innerHTML` / `outerHTML` / `insertAdjacentHTML`。

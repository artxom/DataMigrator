use thiserror::Error;

#[derive(Debug, Error)]
pub enum MigratorError {
    #[error("配置校验失败: {0}")]
    Validation(String),

    #[error("只读安全锁拦截 ({env}): 连接 `{conn_name}` 禁止执行写操作 [{operation}]")]
    ReadOnlyGuardBlocked {
        conn_name: String,
        env: String,
        operation: String,
    },

    #[error("安全校验失败: {0}")]
    Security(String),

    #[error("资源不存在: {0}")]
    NotFound(String),

    #[error("任务冲突: {0}")]
    Conflict(String),

    #[error("用户触发了立即强行中止 (Force Aborted): {0}")]
    ForceAborted(String),

    #[error("不支持的数据库方言或操作: {0}")]
    Unsupported(String),

    #[error("数据库连接或查询错误: {0}")]
    Database(String),

    #[error("凭据保险箱加解密错误: {0}")]
    Crypto(String),

    #[error("本地存储错误: {0}")]
    Storage(String),

    #[error("I/O 错误: {0}")]
    Io(#[from] std::io::Error),

    #[error("序列化错误: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("内部错误: {0}")]
    Internal(String),
}

pub type MigratorResult<T> = Result<T, MigratorError>;

impl MigratorError {
    pub fn is_force_aborted(&self) -> bool {
        match self {
            MigratorError::ForceAborted(_) => true,
            MigratorError::Database(msg) => {
                let lower = msg.to_lowercase();
                lower.contains("cancel")
                    || lower.contains("aborted")
                    || lower.contains("query execution was interrupted")
                    || lower.contains("强行中止")
            }
            _ => false,
        }
    }
}

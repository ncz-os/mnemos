CREATE TABLE IF NOT EXISTS mcp_audit_log (
    id CHAR(36) PRIMARY KEY,
    caller_user_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    `role` VARCHAR(64) NOT NULL,
    tool VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    parameter_shape JSON NOT NULL,
    outcome VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL
        CHECK (outcome IN ('called', 'success', 'failure', 'error', 'denied', 'root_bypass')),
    error_class VARCHAR(128),
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX idx_mcp_audit_log_created (created_at),
    INDEX idx_mcp_audit_log_caller_created (caller_user_id, created_at),
    INDEX idx_mcp_audit_log_tool_created (tool, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

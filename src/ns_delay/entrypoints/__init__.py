"""Pipeline entrypoints package.

Every entrypoint module must expose ``run(config: AppConfig) -> RunResult``.
"""

from ns_delay.entrypoints.base import EntrypointFn, EntrypointModule, RunResult, RunStatus
from ns_delay.entrypoints.run_log import (
    MAX_ERROR_MESSAGE_LENGTH,
    build_run_log_record,
    ensure_run_log_table,
    run_log_ddl,
    truncate_error_message,
    write_run_log,
)
from ns_delay.entrypoints.runner import (
    EntrypointError,
    EntrypointFailedError,
    execute_entrypoint,
    parse_params_json,
    resolve_bundle_root,
    resolve_entrypoint,
    resolve_entrypoint_module_name,
)

__all__ = [
    "EntrypointError",
    "EntrypointFailedError",
    "EntrypointFn",
    "EntrypointModule",
    "MAX_ERROR_MESSAGE_LENGTH",
    "RunResult",
    "RunStatus",
    "build_run_log_record",
    "ensure_run_log_table",
    "execute_entrypoint",
    "parse_params_json",
    "resolve_bundle_root",
    "resolve_entrypoint",
    "resolve_entrypoint_module_name",
    "run_log_ddl",
    "truncate_error_message",
    "write_run_log",
]

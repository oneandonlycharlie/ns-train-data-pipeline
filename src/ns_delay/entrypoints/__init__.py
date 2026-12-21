"""Pipeline entrypoints package.

Every entrypoint module must expose ``run(config: AppConfig) -> RunResult``.
"""

from ns_delay.entrypoints.base import EntrypointFn, EntrypointModule, RunResult, RunStatus

__all__ = [
    "EntrypointFn",
    "EntrypointModule",
    "RunResult",
    "RunStatus",
]

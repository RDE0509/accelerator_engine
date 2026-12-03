"""Stage 'secure' (state: scanning): the intake security scan, the first state of every file run."""

from __future__ import annotations

from sqlalchemy import select

from rda.core.errors import SecurityRejection, StateError
from rda.models import Run
from rda.pipeline.framework import RunContext, RunState, Stage, StageResult
from rda.pipeline.security import get_scanner, run_intake_checks

BLOCKING_STATES_FOR_REPEAT = ("blocked", "failed")


class SecureStage(Stage):
    name = "secure"
    state = RunState.SCANNING

    def precheck(self, ctx: RunContext) -> None:
        if ctx.run.state not in (RunState.QUEUED, RunState.SCANNING, RunState.FAILED):
            raise StateError(f"Intake scan cannot run in state '{ctx.run.state}'.", stage=self.name)

    def _previous_run(self, ctx: RunContext, sha: str) -> str | None:
        other = ctx.session.scalar(
            select(Run.id)
            .where(
                Run.dataset_id == ctx.dataset.id,
                Run.file_sha256 == sha,
                Run.id != ctx.run_id,
                Run.state.notin_(BLOCKING_STATES_FOR_REPEAT),
            )
            .limit(1)
        )
        return other

    def run(self, ctx: RunContext) -> StageResult:
        run = ctx.run
        if run.source_kind != "file":
            return StageResult(self.name, metrics={"skipped": "database source: no file to scan"})
        if not run.raw_key:
            raise StateError("Run has no uploaded file.", stage=self.name, next_action="Upload a file.")
        ext = run.file_ext or ""
        with ctx.store.local_copy("raw", run.raw_key) as path:
            try:
                report = run_intake_checks(
                    path,
                    ext,
                    ctx.settings,
                    previous_run_for_hash=lambda sha: self._previous_run(ctx, sha),
                    scanner=get_scanner(ctx.settings),
                    declared_size=run.file_size,
                )
            except SecurityRejection as rej:
                return self._reject(ctx, rej, path.read_bytes())
        if run.file_sha256 and run.file_sha256 != report.sha256:
            raise StateError(
                "Raw file hash differs from the upload hash; the raw copy may have been modified.",
                stage=self.name,
                next_action="Upload the file again.",
            )
        run.file_sha256 = report.sha256
        run.file_size = report.size
        run.malware_signature_version = report.malware_engine
        ctx.lineage(
            "upload",
            run.file_name or "upload",
            "raw_file",
            f"raw/{run.raw_key}",
            stage=self.name,
            details={"sha256": report.sha256, "size": report.size},
        )
        return StageResult(
            self.name,
            metrics={"sha256": report.sha256, "size": report.size, "malware_engine": report.malware_engine},
        )

    def _reject(self, ctx: RunContext, rej: SecurityRejection, data: bytes) -> StageResult:
        """Move the file to quarantine/rejected_files and block the run with the specific message."""
        run = ctx.run
        name = (run.raw_key or "original").rsplit("/", 1)[-1]
        rejected_key = ctx.key(f"rejected_files/{name}")
        ctx.store.put_bytes("quarantine", rejected_key, data)
        ctx.store.delete_prefix("raw", ctx.prefix + "/")
        import hashlib

        run.file_sha256 = run.file_sha256 or hashlib.sha256(data).hexdigest()
        run.file_size = len(data)
        run.raw_key = None
        if rej.code == "malware_found":
            run.malware_signature_version = rej.malware_engine
        ctx.audit(
            "intake.rejected",
            object_type="run",
            object_id=run.id,
            outcome="denied",
            details={"code": rej.code, "file": run.file_name},
        )
        return StageResult(
            self.name,
            status="blocked",
            next_state=RunState.BLOCKED,
            reason=rej.message,
            metrics={"rejection": rej.code, "quarantine_key": rejected_key},
            notify="run_blocked",
        )

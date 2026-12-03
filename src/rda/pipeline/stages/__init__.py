"""The six pipeline stages, in run order."""

from __future__ import annotations

from rda.pipeline.framework import Stage
from rda.pipeline.stages.ingest import IngestStage
from rda.pipeline.stages.mask import MaskStage
from rda.pipeline.stages.profile import ProfileStage
from rda.pipeline.stages.publish import PublishStage
from rda.pipeline.stages.secure import SecureStage
from rda.pipeline.stages.validate import ValidateStage

STAGE_ORDER = ["secure", "ingest", "profile", "validate", "mask", "publish"]
PRE_APPROVAL = ["secure", "ingest", "profile"]
POST_APPROVAL = ["validate", "mask", "publish"]


def default_stages() -> dict[str, Stage]:
    stages: list[Stage] = [
        SecureStage(),
        IngestStage(),
        ProfileStage(),
        ValidateStage(),
        MaskStage(),
        PublishStage(),
    ]
    return {s.name: s for s in stages}

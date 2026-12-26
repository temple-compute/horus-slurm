#
# horus-slurm
# Copyright (c) 2026 Temple Compute
#
# MIT License
#
"""
Entry point for the Slurm job probe, which needs horus-resource-monitor. The
plugin works without it, so its absence is not an error.
"""

from horus_runtime.logging import horus_logger

from horus_slurm.i18n import tr as _

try:
    import horus_slurm.probe  # noqa: F401
except ModuleNotFoundError as exc:
    # Anything else missing, or a broken monitor, is still an error.
    if exc.name != "horus_resource_monitor":
        raise
    horus_logger.log.debug(
        _("horus-resource-monitor is not installed; usage is not measured")
    )

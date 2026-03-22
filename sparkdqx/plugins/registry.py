"""
sparkdqx.plugins.registry
~~~~~~~~~~~~~~~~~~~~~~~~~~
Plugin registry with entry_points auto-discovery and manual registration.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

import logging
from typing import Dict, List, Optional, Type

from sparkdqx.core.models import BaseCheck

logger = logging.getLogger("sparkdqx.plugins")


class PluginRegistry:
    """Auto-discovers and registers check plugins from ``sparkdqx.checks`` entry_points.

    Plugins are loaded fail-soft — an import error in one plugin does not
    crash the host pipeline.
    """

    _registry: Dict[str, Type[BaseCheck]] = {}
    _loaded: bool = False

    @classmethod
    def load(cls) -> "PluginRegistry":
        """Scan installed packages for ``sparkdqx.checks`` entry point group."""
        if cls._loaded:
            return cls()

        try:
            from importlib.metadata import entry_points
            eps = entry_points(group="sparkdqx.checks")
            for ep in eps:
                try:
                    check_cls = ep.load()
                    if issubclass(check_cls, BaseCheck):
                        cls._registry[ep.name] = check_cls
                        logger.debug("Loaded plugin check: %s → %s", ep.name, check_cls)
                    else:
                        logger.warning(
                            "Plugin '%s' (%s) does not subclass BaseCheck — skipping.",
                            ep.name, ep.value,
                        )
                except Exception as exc:
                    logger.warning(
                        "Failed to load plugin check '%s': %s", ep.name, exc
                    )
        except Exception as exc:
            logger.warning("entry_points discovery failed: %s", exc)

        cls._loaded = True
        return cls()

    @classmethod
    def register(cls, check_cls: Type[BaseCheck], name: Optional[str] = None) -> None:
        """Manually register a check class.

        Parameters
        ----------
        check_cls:
            The ``BaseCheck`` subclass to register.
        name:
            Override the check_id key. Defaults to ``check_cls().check_id``.
        """
        if not issubclass(check_cls, BaseCheck):
            raise TypeError(f"{check_cls} must be a subclass of BaseCheck.")
        if name:
            key = name
        else:
            # check_id is an abstract property on BaseCheck subclasses; access it
            # via a temporary instance (all BaseCheck constructors use keyword-only
            # args with defaults, so zero-arg instantiation works).
            try:
                key = check_cls().check_id
            except Exception:
                key = check_cls.__name__
        cls._registry[key] = check_cls
        logger.debug("Manually registered plugin check: %s", key)

    @classmethod
    def list_checks(cls) -> List[str]:
        """Return all registered plugin check_id keys."""
        return sorted(cls._registry.keys())

    @classmethod
    def get(cls, check_id: str) -> Optional[Type[BaseCheck]]:
        return cls._registry.get(check_id)

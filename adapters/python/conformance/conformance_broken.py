"""A module that fails to import, so that discovery can report it."""

raise RuntimeError("conformance_broken fails to import")

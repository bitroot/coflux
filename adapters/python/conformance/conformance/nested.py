"""A submodule, so that discovery can be asked for a package or for one module."""

import coflux as cf


@cf.task()
def leaf():
    return "leaf"

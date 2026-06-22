"""
rusium._compat — asyncio compatibility layer.
"""

from . import run as _rusium_run


def run(coro):
    """Drop-in for asyncio.run()."""
    return _rusium_run(coro)

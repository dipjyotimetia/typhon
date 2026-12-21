"""Typhon SDK for Python.

- :mod:`typhon_sdk.adapter`: write a sidecar adapter for any protocol the
  engine does not run itself (typhon.adapter.v1).
- :mod:`typhon_sdk.client`: submit, watch and cancel runs on a multi-run
  controller (``typhon controller serve``).
- :mod:`typhon_sdk.proto`: the generated code of every v1 contract.
"""

from typhon_sdk._version import CONTRACT_VERSION, __version__

__all__ = ["CONTRACT_VERSION", "__version__"]

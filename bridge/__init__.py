"""genbridge — a request proxy bridging two generations of backends.

The old backend speaks a two-confirmation protocol (SUBMIT -> ACCEPT -> RESULT);
the new backend speaks a one-shot protocol (CALL -> FINAL).  This package
implements the proxy, persistent correlation, cutover strategies, scripted
stub backends and the connection-occupancy measurement harness.
"""

__version__ = "1.0.0"

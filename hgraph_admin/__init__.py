"""
Setting up and looking after a deployment.

Modules:
- customer_file.py: Reads and checks the file that describes a customer (pure).
- customer_setup.py: Compares that file with the stores and applies the differences.
- readiness.py: What would stop a deployment from trading (pure).
- backup.py: Backs a deployment up to one file, and restores it.
- commands.py: The ``hgraph-tools customer``, ``prices`` and ``backup`` commands.
"""

__all__ = ()

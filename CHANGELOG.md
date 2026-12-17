# Changelog

## 0.2.1

- Oracle: `TIMESTAMP(0)` columns and expressions (also `WITH TIME ZONE` / `WITH LOCAL TIME ZONE`) are named from
  the driver metadata instead of requiring a declared `datatype`. python-oracledb reports their scale as `None`,
  which is now read as precision 0.
- Oracle: the `cx_Oracle` fallback is removed; the driver is `oracledb` only (`pip install diffdb-core[oracle]`).

# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- With `DF_SCRIPTING_DISABLE=all`, connection values with `;`, `{`, `}` or line breaks are refused (503).
- Connection checks and debug details use the ODBC driver of the connection string (`/opt/simba/spark/lib/64/libsparkodbc_sb64.so`); `options.driver_path` does not change the driver.

## [0.1.4] - 2026-11-18
- Stability and reliability improvements.

# df-databricks
DreamFactory Databricks support.


## Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), host, port, HTTP path, token and database must not contain `;`, `{`, `}` or line
breaks. This is checked when the configuration is saved and when the service connects, and answers 503. With the
setting unset, or naming only some engines, the service works as before.

## Overview

DreamFactory is a secure, self-hosted enterprise data access platform that provides governed API access to any data source, connecting enterprise applications and on-prem LLMs with role-based access and identity passthrough.

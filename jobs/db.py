"""PostgreSQL connection for the jobs. Every detail comes from the environment
(PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD), which docker-compose.yml sets
from .env, so no password is ever written in code."""

import psycopg


def connect() -> psycopg.Connection:
    # With no arguments, psycopg reads the standard PG* environment variables.
    return psycopg.connect(autocommit=False)

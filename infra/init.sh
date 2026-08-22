#!/usr/bin/env bash
# One Postgres container, five isolated databases, five least-privilege roles.
# ADR-0003. No cross-database grants, no postgres_fdw, no dblink.
#
# A .sh rather than a .sql because passwords come from the environment. The
# heredoc is quoted so the shell never expands them; psql substitutes :'name'
# as a quoted SQL literal, so a password containing a quote cannot end the
# statement.
set -euo pipefail

: "${ORDER_DB_PASSWORD:?set it in .env}" "${SAGA_DB_PASSWORD:?set it in .env}" \
  "${PAYMENT_DB_PASSWORD:?set it in .env}" "${INVENTORY_DB_PASSWORD:?set it in .env}" \
  "${NOTIFY_DB_PASSWORD:?set it in .env}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" \
  -v order_pw="$ORDER_DB_PASSWORD" \
  -v saga_pw="$SAGA_DB_PASSWORD" \
  -v payment_pw="$PAYMENT_DB_PASSWORD" \
  -v inventory_pw="$INVENTORY_DB_PASSWORD" \
  -v notify_pw="$NOTIFY_DB_PASSWORD" <<-'EOSQL'
	CREATE ROLE order_svc     LOGIN PASSWORD :'order_pw';
	CREATE ROLE saga_svc      LOGIN PASSWORD :'saga_pw';
	CREATE ROLE payment_svc   LOGIN PASSWORD :'payment_pw';
	CREATE ROLE inventory_svc LOGIN PASSWORD :'inventory_pw';
	CREATE ROLE notify_svc    LOGIN PASSWORD :'notify_pw';

	CREATE DATABASE orderdb        OWNER order_svc;
	CREATE DATABASE sagadb         OWNER saga_svc;
	CREATE DATABASE paymentdb      OWNER payment_svc;
	CREATE DATABASE inventorydb    OWNER inventory_svc;
	CREATE DATABASE notificationdb OWNER notify_svc;

	-- Without this every role can connect everywhere and the isolation is a
	-- comment rather than a constraint.
	REVOKE CONNECT ON DATABASE orderdb, sagadb, paymentdb, inventorydb,
	                           notificationdb FROM PUBLIC;

	GRANT CONNECT ON DATABASE orderdb        TO order_svc;
	GRANT CONNECT ON DATABASE sagadb         TO saga_svc;
	GRANT CONNECT ON DATABASE paymentdb      TO payment_svc;
	GRANT CONNECT ON DATABASE inventorydb    TO inventory_svc;
	GRANT CONNECT ON DATABASE notificationdb TO notify_svc;
EOSQL

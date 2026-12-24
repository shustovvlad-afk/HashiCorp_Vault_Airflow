# Sandbox metadata database: retain PostgreSQL 16, change only its OS identity.
FROM postgres:16-alpine

USER root
RUN test "$(id -u postgres)" = 70 \
 && test "$(id -g postgres)" = 70 \
 && ! grep -q '^[^:]*:[^:]*:10001:' /etc/passwd \
 && ! grep -q '^[^:]*:[^:]*:10001:' /etc/group \
 && sed -i 's/^postgres:x:70:70:/postgres:x:10001:10001:/' /etc/passwd \
 && sed -i 's/^postgres:x:70:/postgres:x:10001:/' /etc/group \
 && chown -R 10001:10001 /var/lib/postgresql /var/run/postgresql

USER 10001:10001
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD pg_isready -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-postgres}" >/dev/null 2>&1 || exit 1

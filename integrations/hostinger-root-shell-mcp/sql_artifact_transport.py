"""Checksum-pinned SQL transport. Database ACLs, not text filtering, are
the security boundary. Never return credentials or SQL output."""
import asyncio
import gzip
import hashlib
import os
from pathlib import Path
import re
import shlex
import stat

from remote_transport import scope_for, assert_scope, database_identity, ssh, ssh_args, PRODUCTION_READ_SCOPES
from registry import validate_sql_artifact_job

ARTIFACT_DIR = Path(os.environ.get("MIGRATION_SQL_DIR", "/run/mad4b/sql-artifacts"))
MAX_BYTES = 4 * 1024**3
CHUNK = 1024 * 1024
EXEC_SECONDS = 900
ALLOWED = {"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER",
           "INDEX", "REFERENCES", "LOCK TABLES", "CREATE TEMPORARY TABLES",
           "CREATE VIEW", "SHOW VIEW"}


def grants_are_scoped(lines, database):
    exact_pattern = database.replace("_", r"\_")
    scope_name = chr(96) + exact_pattern + chr(96) + ".*"
    found = set()
    for line in lines:
        m = re.fullmatch(r"GRANT (.+?) ON (.+?) TO (.+)", line)
        if not m or re.search(r"\bWITH\s+GRANT\s+OPTION\b", line, re.I):
            return False
        privileges, scope, _ = m.groups()
        if scope == "*.*" and privileges == "USAGE":
            continue
        if scope != scope_name:
            return False
        permissions = {x.strip().upper() for x in privileges.split(",")}
        if not permissions or not permissions <= ALLOWED:
            return False
        found.update(permissions)
    return {"SELECT", "INSERT", "UPDATE", "DELETE"} <= found


def open_artifact(filename, expected):
    directory = ARTIFACT_DIR
    if (not directory.is_dir() or directory.is_symlink() or directory.resolve() != directory.absolute()
            or directory.stat().st_uid != os.geteuid() or directory.stat().st_mode & 0o077):
        raise ValueError("private_sql_directory_not_ready")
    fd = os.open(directory / filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    source = os.fdopen(fd, "rb")
    try:
        st = os.fstat(source.fileno())
        if (not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid()
                or st.st_mode & 0o077 or st.st_nlink != 1 or not 0 < st.st_size <= MAX_BYTES):
            raise ValueError("sql_artifact_not_private_or_size_invalid")
        digest = hashlib.sha256()
        while chunk := source.read(CHUNK):
            digest.update(chunk)
        if digest.hexdigest() != expected:
            raise ValueError("sql_artifact_digest_mismatch")
        source.seek(0)
        reader = gzip.GzipFile(fileobj=source, mode="rb") if filename.endswith(".gz") else source
        total = 0
        while chunk := reader.read(CHUNK):
            total += len(chunk)
            if total > MAX_BYTES:
                raise ValueError("sql_expanded_size_limit")
        if not total:
            raise ValueError("sql_artifact_empty")
        reader.seek(0)
        return source, reader, total
    except BaseException:
        source.close()
        raise


async def dedicated_client(target, scope, root, expected_db):
    wp, db_hash = await database_identity(target, scope, root)
    if db_hash != expected_db:
        raise ValueError("database_scope_mismatch")
    production = PRODUCTION_READ_SCOPES.get(target["id"] + ":production")
    if not production:
        raise ValueError("production_comparison_scope_missing")
    _, production_hash = await database_identity(target, production, await assert_scope(target, production))
    if production_hash == db_hash:
        raise ValueError("staging_database_matches_production")
    database = await ssh(target, wp + " config get DB_NAME --type=constant")
    if not re.fullmatch(r"[A-Za-z0-9_]{1,64}", database) or hashlib.sha256(database.encode()).hexdigest() != db_hash:
        raise ValueError("database_identity_changed")
    home = root.split("/domains/", 1)[0]
    cnf = home + "/.mad4b/staging-db.cnf"
    quoted = shlex.quote(cnf)
    check = ("test -f " + quoted + " && test ! -L " + quoted
             + " && test \"$(realpath " + quoted + ")\" = " + quoted
             + " && test \"$(stat -c %a " + quoted + ")\" = 600"
             + " && test \"$(stat -c %u " + quoted + ")\" = \"$(id -u)\" && echo ready")
    if await ssh(target, check) != "ready":
        raise ValueError("dedicated_database_credentials_not_ready")
    client = ("mariadb --defaults-file=" + quoted + " --batch --skip-column-names"
              + " --raw --binary-mode --local-infile=0 --database=" + shlex.quote(database))
    identity_sql = "SELECT SHA2(CONCAT(@@hostname,':',@@port,'/',DATABASE()),256)"
    wp_identity = await ssh(target, wp + " eval " + shlex.quote(
        "global $wpdb; echo $wpdb->get_var(" + '"' + identity_sql + '"' + ");"))
    probe = await ssh(target, client + " --execute=" + shlex.quote(
        identity_sql + "; SHOW GRANTS; SELECT 'MAD4B_GRANTS_END';"))
    lines = probe.splitlines()
    if (len(lines) < 3 or not re.fullmatch(r"[a-f0-9]{64}", wp_identity)
            or lines[0] != wp_identity or lines[-1] != "MAD4B_GRANTS_END"
            or not grants_are_scoped(lines[1:-1], database)):
        raise ValueError("dedicated_database_acl_unverified")
    return client


async def stream_script(target, command, reader, expected_bytes):
    opts, destination = ssh_args(target)
    proc = await asyncio.create_subprocess_exec(
        "ssh", "-F", "/dev/null", "-T", "-p", str(target["port"] or 22),
        *opts, destination, command, stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    sent = 0
    try:
        async with asyncio.timeout(EXEC_SECONDS):
            while chunk := reader.read(CHUNK):
                proc.stdin.write(chunk)
                await proc.stdin.drain()
                sent += len(chunk)
            proc.stdin.close()
            code = await proc.wait()
        return code == 0 and sent == expected_bytes, sent
    except (OSError, TimeoutError):
        return False, sent
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def execute_sql_artifact(target_id, scope_id, operation, filename, expected_sha256):
    result = {"contract": "mad4b.registry-sql-artifact.v1", "scope": scope_id, "operation": operation}
    source = reader = None
    dispatched = False
    try:
        target, scope = scope_for(target_id, scope_id)
        job = validate_sql_artifact_job(target.get("staging_sql_artifact_job"))
        if not job:
            raise ValueError("staging_sql_artifact_job_not_enrolled")
        if (job["site_uuid"] != scope["site_uuid"] or job["operation"] != operation
                or job["filename"] != filename or job["sha256"] != expected_sha256):
            raise ValueError("exact_sql_artifact_job_mismatch")
        source, reader, size = open_artifact(filename, expected_sha256)
        root = await assert_scope(target, scope)
        command = await dedicated_client(target, scope, root, job["database_name_sha256"])
        dispatched = True
        ok, sent = await stream_script(target, command, reader, size)
        return {**result, "state": "EXECUTED_REQUIRES_READBACK" if ok else "OUTCOME_UNKNOWN",
                "sha256": expected_sha256, "bytes_streamed": sent,
                "mutation_performed": None, "readback_verified": False,
                "retry_requires_verification": True}
    except (OSError, ValueError, EOFError, KeyError) as exc:
        return {**result, "state": "OUTCOME_UNKNOWN" if dispatched else "DENIED",
                "reason": "execution_unverified" if dispatched else
                          (str(exc) if isinstance(exc, ValueError) else "artifact_or_transport_unavailable"),
                "mutation_performed": None if dispatched else False}
    finally:
        if reader is not None and reader is not source:
            reader.close()
        if source is not None:
            source.close()

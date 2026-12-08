"""Build the catalog seed from a read-only snapshot of local PostgreSQL."""
import argparse
from collections import Counter
from getpass import getpass
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "socialapp"
DESTINATION = "reccool_staging_seed"
AUTHOR = "Admin"
BASE = {"host": "127.0.0.1", "hostaddr": "127.0.0.1", "port": 5432, "connect_timeout": 5}
COUNTS = {"movie": 650, "series": 350}
BASELINE_TABLES = {"django_migrations", "django_content_type", "auth_permission", "auth_user", "core_profile"}

COLUMNS_QUERY = """
    SELECT attname, format_type(atttypid, atttypmod), attnotnull, attidentity, attgenerated
    FROM pg_attribute
    WHERE attrelid = 'public.core_movie'::regclass AND attnum > 0 AND NOT attisdropped
    ORDER BY attname
"""
CONSTRAINTS_QUERY = """
    SELECT contype, pg_get_constraintdef(oid), convalidated
    FROM pg_constraint WHERE conrelid = 'public.core_movie'::regclass
    ORDER BY 1, 2, 3
"""
SELECTION = """
WITH eligible AS (
    SELECT id, type, external_votes, release_year,
           coalesce(nullif(trim(split_part(genre, ',', 1)), ''), '(sin género)') AS genre_group,
           (nullif(trim(director), '') IS NOT NULL)::int
           + (nullif(trim(cast_members), '') IS NOT NULL)::int
           + (nullif(trim(title_spanish), '') IS NOT NULL
              AND lower(trim(title_spanish)) <> lower(trim(title_english)))::int
           + (search_vector IS NOT NULL)::int AS quality
    FROM public.core_movie
    WHERE type IN ('movie', 'series')
      AND nullif(trim(title_english), '') IS NOT NULL
      AND nullif(trim(image), '') IS NOT NULL
      AND (nullif(trim(synopsis), '') IS NOT NULL OR nullif(trim(synopsis_es), '') IS NOT NULL)
      AND tmdb_id > 0
), popularity AS (
    SELECT *, ntile(4) OVER (PARTITION BY type ORDER BY external_votes DESC, id) AS popularity_group
    FROM eligible
), within_group AS (
    SELECT *, row_number() OVER (
        PARTITION BY type, genre_group, release_year / 10, popularity_group
        ORDER BY quality DESC, md5(id::text), id
    ) AS group_rank
    FROM popularity
), ranked AS (
    SELECT id, type, row_number() OVER (
        PARTITION BY type ORDER BY group_rank, popularity_group, md5(id::text), id
    ) AS rank
    FROM within_group
)
SELECT id FROM ranked
WHERE (type = 'movie' AND rank <= %s) OR (type = 'series' AND rank <= %s)
ORDER BY id
"""


def verify_connection(cursor, name, read_only):
    cursor.execute("""
        SELECT current_database(), host(inet_server_addr()), inet_server_port(),
               current_setting('transaction_read_only')
    """)
    expected = (name, BASE["host"], BASE["port"], "on" if read_only else "off")
    if cursor.fetchone() != expected:
        raise RuntimeError(f"Conexión inesperada para {name}.")


def schema(cursor):
    cursor.execute(COLUMNS_QUERY)
    columns = cursor.fetchall()
    cursor.execute(CONSTRAINTS_QUERY)
    return columns, cursor.fetchall()


def select_catalog(source, fields):
    source.execute(SELECTION, tuple(COUNTS.values()))
    ids = [row[0] for row in source.fetchall()]
    source.execute(sql.SQL("SELECT {} FROM public.core_movie WHERE id = ANY(%s) ORDER BY id").format(
        sql.SQL(", ").join(map(sql.Identifier, fields))
    ), (ids,))
    rows = source.fetchall()
    distribution = Counter(row[fields.index("type")] for row in rows)
    if distribution != COUNTS:
        raise RuntimeError(f"Muestra insuficiente: {dict(distribution)}.")
    source.execute("""
        SELECT CASE
            WHEN type IS NULL OR type NOT IN ('movie', 'series') THEN 'tipo no elegible'
            WHEN nullif(trim(title_english), '') IS NULL THEN 'sin título inglés'
            WHEN nullif(trim(image), '') IS NULL THEN 'sin imagen'
            WHEN nullif(trim(synopsis), '') IS NULL AND nullif(trim(synopsis_es), '') IS NULL
                THEN 'sin sinopsis'
            WHEN tmdb_id IS NULL OR tmdb_id <= 0 THEN 'sin ID TMDb válido'
            ELSE 'elegible fuera de la muestra'
        END AS reason, count(*)
        FROM public.core_movie
        WHERE NOT (id = ANY(%s))
        GROUP BY reason ORDER BY reason
    """, (ids,))
    return ids, rows, distribution, source.fetchall()


def report(fields, rows, distribution, omitted):
    genres = Counter()
    years = Counter()
    for row in rows:
        genres.update(set(filter(None, (genre.strip() for genre in (row[fields.index("genre")] or "").split(",")))) or {"(sin género)"})
        years[row[fields.index("release_year")] or 0] += 1
    print("Tipos:", dict(distribution))
    print("Géneros (un título puede contribuir a varios):", dict(sorted(genres.items())))
    print("Años (0 representa el año desconocido):", dict(sorted(years.items())))
    print("Omitidos por primer motivo aplicable:", dict(omitted))


def verify_seed_data(cursor, ids, author_id):
    cursor.execute("SELECT id, author_id FROM public.core_movie ORDER BY id")
    if cursor.fetchall() != [(movie_id, author_id) for movie_id in ids]:
        raise RuntimeError("Las películas existentes no corresponden a la muestra esperada con autor Admin.")
    cursor.execute("""
        SELECT count(*) FROM public.core_movie
        WHERE search_vector IS NOT NULL AND search_vector <> ''::tsvector
          AND tmdb_id > 0 AND nullif(trim(title_english), '') IS NOT NULL
    """)
    if cursor.fetchone()[0] != len(ids):
        raise RuntimeError("Faltan títulos, datos TMDb o vectores de búsqueda.")



def verify_catalog_fields(cursor, fields, rows):
    cursor.execute(sql.SQL("SELECT {} FROM public.core_movie ORDER BY id").format(
        sql.SQL(", ").join(map(sql.Identifier, fields))
    ))
    if cursor.fetchall() != rows:
        raise RuntimeError("Los campos del cat?logo difieren de la muestra de origen.")


def configure_destination(password):
    sys.path.insert(0, str(ROOT))
    os.environ.update({
        "DJANGO_SETTINGS_MODULE": "config.settings",
        "PYTHON_DOTENV_DISABLED": "1",
        "DATABASE_URL": " ",
        "DB_PASSWORD": "",
        "R2_ACCESS_KEY_ID": " ", "PROTECTED_REACTION_VIDEOS": "0",
    })
    import django
    from django.conf import settings
    if settings.configured:
        raise RuntimeError("Se requiere un proceso nuevo sin configuraci?n previa de Django.")
    settings.DATABASES = {"default": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": DESTINATION,
        "HOST": BASE["host"],
        "PORT": BASE["port"],
        "USER": "postgres",
        "PASSWORD": password or "",
        "OPTIONS": {"hostaddr": BASE["hostaddr"], "connect_timeout": BASE["connect_timeout"]},
    }}
    django.setup()


def check_destination():
    from django.db import OperationalError, connection

    try:
        with connection.cursor() as cursor:
            verify_connection(cursor, DESTINATION, read_only=False)
            cursor.execute("""
                SELECT current_user,
                       has_table_privilege('public.core_movie', 'INSERT'),
                       has_table_privilege('public.auth_user', 'INSERT')
            """)
            if cursor.fetchone() != ("postgres", True, True):
                raise RuntimeError("El destino no usa postgres con permiso de escritura.")
    except OperationalError:
        raise SystemExit(
            f"No se pudo abrir la conexi?n Django de postgres a "
            f"{DESTINATION} en {BASE['host']}:{BASE['port']}. "
            "Comprueba la contrase?a vigente del rol local postgres y que el servidor est? disponible."
        ) from None
    print(f"Conexi?n Django verificada: postgres, {DESTINATION}, {BASE['host']}:{BASE['port']}. Sin escrituras.")


def write_catalog(source_schema, fields, rows, ids):
    from django.contrib.auth import get_user_model
    from django.db import connection, transaction

    users = get_user_model().objects
    with transaction.atomic():
        with connection.connection.cursor() as cursor:
            verify_connection(cursor, DESTINATION, read_only=False)
            cursor.execute("SELECT pg_advisory_xact_lock(824096352)")
            if schema(cursor) != source_schema:
                raise RuntimeError("Las columnas, tipos, nulabilidad o restricciones de core_movie difieren.")
            cursor.execute("""
                SELECT EXISTS (SELECT 1 FROM public.django_migrations
                               WHERE app = 'core' AND name = '0080_video_comment_storage')
            """)
            if not cursor.fetchone()[0]:
                raise RuntimeError("Falta core.0080 en el destino.")
            cursor.execute("""
                SELECT schemaname, tablename FROM pg_tables
                WHERE schemaname NOT IN ('information_schema', 'pg_catalog')
                  AND schemaname NOT LIKE 'pg_%'
            """)
            tables = cursor.fetchall()
            if any(schema_name != "public" for schema_name, _ in tables):
                raise RuntimeError("El destino contiene tablas fuera del esquema public.")
            # Freeze app writes while checking that this database is a clean seed.
            for _, table in sorted(tables):
                cursor.execute(sql.SQL("LOCK TABLE public.{} IN SHARE ROW EXCLUSIVE MODE").format(sql.Identifier(table)))
                if table in BASELINE_TABLES or table == "core_movie":
                    continue
                cursor.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM public.{})").format(sql.Identifier(table)))
                if cursor.fetchone()[0]:
                    raise RuntimeError(f"Datos inesperados en el destino: {table}.")
            existing_users = list(users.values_list("id", "username"))
            if any(username != AUTHOR for _, username in existing_users):
                raise RuntimeError("El destino contiene usuarios distintos de Admin.")
            cursor.execute("SELECT user_id FROM public.core_profile")
            if any((user_id, AUTHOR) not in existing_users for (user_id,) in cursor.fetchall()):
                raise RuntimeError("El destino contiene perfiles ajenos a Admin.")
            admin = users.filter(username=AUTHOR).first()
            if admin and (admin.has_usable_password() or admin.is_staff or admin.is_superuser):
                raise RuntimeError("Admin preexistente tiene credenciales activas o privilegios inesperados.")
            cursor.execute("SELECT EXISTS (SELECT 1 FROM public.core_movie)")
            if cursor.fetchone()[0]:
                if admin is None:
                    raise RuntimeError("El destino tiene pel?culas sin el autor Admin esperado.")
                verify_seed_data(cursor, ids, admin.pk)
                verify_catalog_fields(cursor, fields, rows)
                print("Importación existente verificada. Filas insertadas: 0.")
                return
            admin, created = users.get_or_create(username=AUTHOR)
            if created:
                admin.set_unusable_password()
                admin.save(update_fields=["password"])
            elif admin.has_usable_password():
                raise RuntimeError("Admin preexistente tiene credenciales activas. Revísalo antes de preparar un respaldo reutilizable.")
            if admin.is_staff or admin.is_superuser:
                raise RuntimeError("Admin preexistente tiene privilegios inesperados.")
            columns = [*fields, "author_id"]
            cursor.executemany(sql.SQL("INSERT INTO public.core_movie ({}) VALUES ({})").format(
                sql.SQL(", ").join(map(sql.Identifier, columns)),
                sql.SQL(", ").join(sql.Placeholder() for _ in columns),
            ), [(*row, admin.pk) for row in rows])
            # Restart transactionally after preserving the original explicit IDs.
            cursor.execute("SELECT pg_get_serial_sequence('public.core_movie', 'id')")
            sequence = sql.Identifier(*cursor.fetchone()[0].split("."))
            cursor.execute(sql.SQL("ALTER SEQUENCE {} RESTART WITH {}").format(sequence, sql.Literal(max(ids) + 1)))
            cursor.execute("SET CONSTRAINTS ALL IMMEDIATE")
            verify_seed_data(cursor, ids, admin.pk)
            verify_catalog_fields(cursor, fields, rows)
    print(f"Filas insertadas: {len(ids)}.")



def make_backup(folder, pg_bin, password, ids, source_schema, fields, rows, *, user="postgres"):
    folder = folder.resolve()
    if folder == ROOT or ROOT in folder.parents:
        raise RuntimeError("El respaldo debe quedar fuera del repositorio.")
    folder.mkdir(parents=True, exist_ok=True)
    output = folder / "reccool_staging_seed.dump"
    if output.exists():
        raise RuntimeError("Ya existe reccool_staging_seed.dump en la carpeta indicada.")
    partial = folder / f"reccool_staging_seed.{uuid4().hex}.partial"
    cli = {"PGHOSTADDR": BASE["host"], "PGCONNECT_TIMEOUT": "5"}
    if password:
        cli["PGPASSWORD"] = password
    environment = {**os.environ, **cli}
    endpoint = ["--host", BASE["host"], "--port", str(BASE["port"]), "--username", user, "--no-password"]
    dump = pg_bin / "pg_dump.exe"
    restore = pg_bin / "pg_restore.exe"
    with partial.open("xb") as stream:
        subprocess.run([str(dump), *endpoint, "--dbname", DESTINATION, "--format=custom",
                        "--no-owner", "--no-privileges"], stdout=stream, env=environment, check=True)
    # A unique database prevents a restore from targeting a preexisting database.
    rehearsal = f"reccool_seed_restore_{uuid4().hex[:12]}"
    with psycopg.connect(**BASE, dbname=DESTINATION, user=user, password=password, autocommit=True) as conn:
        with conn.cursor() as cursor:
            verify_connection(cursor, DESTINATION, read_only=False)
            cursor.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(sql.Identifier(rehearsal)))
    print(f"Base local de restauraci?n: {rehearsal}", flush=True)
    subprocess.run([str(restore), *endpoint, "--dbname", rehearsal, "--no-owner", "--no-privileges",
                    "--single-transaction", "--exit-on-error", str(partial)], env=environment, check=True)
    with psycopg.connect(**BASE, dbname=rehearsal, user=user, password=password) as conn:
        conn.read_only = True
        with conn.cursor() as cursor:
            verify_connection(cursor, rehearsal, read_only=True)
            if schema(cursor) != source_schema:
                raise RuntimeError("El esquema restaurado no coincide.")
            cursor.execute("SELECT id, username FROM public.auth_user")
            [(author_id, username)] = cursor.fetchall()
            if username != AUTHOR:
                raise RuntimeError("Autor restaurado inesperado.")
            verify_seed_data(cursor, ids, author_id)
            verify_catalog_fields(cursor, fields, rows)
            cursor.execute("SELECT app, name FROM public.django_migrations ORDER BY app, name")
            migrations = cursor.fetchall()
            if ("core", "0080_video_comment_storage") not in migrations:
                raise RuntimeError("Falta core.0080 en el respaldo restaurado.")
            cursor.execute("SELECT pg_database_size(current_database())")
            size = cursor.fetchone()[0]
            if size >= 1_000_000_000:
                raise RuntimeError("La base restaurada excede el l?mite de 1 GB.")
            print(f"Base restaurada: {size} bytes. Migraciones: {dict(Counter(app for app, _ in migrations))}.")
    # On Windows rename refuses to overwrite an existing file.
    partial.rename(output)
    print(f"Respaldo verificado: {output} ({output.stat().st_size} bytes).")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preview", action="store_true", help="Solo muestrear el origen en modo lectura.")
    modes.add_argument("--check-target", action="store_true", help="Verificar la conexi?n Django al destino sin escribir.")
    parser.add_argument("--source-user", default="postgres", help="Rol local para el origen.")
    parser.add_argument("--local-dotenv-source", action="store_true", help="Leer solo DB_USER y DB_PASSWORD de .env para el origen.")
    parser.add_argument("--prompt-password", action="store_true", help="Solicitar contraseña local de postgres sin eco.")
    parser.add_argument("--backup-dir", type=Path, help="Carpeta externa para respaldar y ensayar la restauraci?n local.")
    parser.add_argument("--pg-bin", type=Path, default=Path(r"C:\Program Files\PostgreSQL\18\bin"))
    args = parser.parse_args()
    if (args.preview or args.check_target) and args.backup_dir:
        parser.error("Los modos de diagn?stico no crean respaldos.")
    if args.backup_dir:
        folder = args.backup_dir.resolve()
        if folder == ROOT or ROOT in folder.parents or (folder / "reccool_staging_seed.dump").exists():
            parser.error("Se requiere una carpeta externa sin un respaldo del mismo nombre.")
        if not all((args.pg_bin / name).is_file() for name in ("pg_dump.exe", "pg_restore.exe")):
            parser.error("No se encontraron pg_dump.exe y pg_restore.exe en --pg-bin.")
    if subprocess.check_output(["git", "branch", "--show-current"], cwd=ROOT, text=True).strip() != "staging":
        raise RuntimeError("Ejecutar exclusivamente en staging.")
    for key in list(os.environ):
        if key.upper().startswith("PG"):
            del os.environ[key]
    if args.prompt_password and not sys.stdin.isatty():
        parser.error("La contrase?a debe introducirse desde una terminal interactiva.")
    password = getpass("Contraseña de postgres local: ") if args.prompt_password else None
    if args.prompt_password and not password:
        parser.error("La contrase?a no puede estar vac?a.")
    if not args.preview:
        configure_destination(password)
        check_destination()
        if args.check_target:
            return
    source_user, source_password = args.source_user, password if args.source_user == "postgres" else None
    if args.local_dotenv_source:
        from dotenv import dotenv_values
        local = dotenv_values(ROOT / ".env", interpolate=False)
        source_user, source_password = local.get("DB_USER"), local.get("DB_PASSWORD")
        if not source_user:
            raise RuntimeError("Falta DB_USER en el .env local.")
    with psycopg.connect(
        **BASE, dbname=SOURCE, user=source_user, password=source_password, options="-c default_transaction_read_only=on"
    ) as connection:
        connection.read_only = True
        connection.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with connection.cursor() as source:
            verify_connection(source, SOURCE, read_only=True)
            source_schema = schema(source)
            # Keep source IDs and search fields. The DB trigger derives search_vector.
            fields = [name for name, _, _, _, generated in source_schema[0]
                      if not generated and name not in {"author_id", "search_vector"}]
            ids, rows, distribution, omitted = select_catalog(source, fields)
    report(fields, rows, distribution, omitted)
    if not args.preview:
        write_catalog(source_schema, fields, rows, ids)
        if args.backup_dir:
            make_backup(args.backup_dir, args.pg_bin, password, ids, source_schema, fields, rows)


if __name__ == "__main__":
    main()

# Catálogo reducido de ReCCool para staging

## Preparación local

Usar el backend en `staging` desde una terminal PowerShell. El importador fija PostgreSQL en `127.0.0.1:5432`. Lee `socialapp` con una transacción de solo lectura y snapshot repetible, y la única base en la que importa datos es `reccool_staging_seed`. Para revisar selección y exclusiones con el rol local de Django:

```powershell
Set-Location -LiteralPath 'C:\dev\apss-social-Movies'
.\venv\Scripts\python.exe -B scripts/build_staging_catalog_seed.py --preview --local-dotenv-source
```

Antes de importar, verificar el destino con la contrase?a vigente del rol local `postgres`:

```powershell
.\venv\Scripts\python.exe -B scripts/build_staging_catalog_seed.py --check-target --prompt-password
```

Este diagn?stico conecta con Django y solo hace consultas SELECT. La carga repite la comprobaci?n antes de seleccionar el cat?logo. `--local-dotenv-source` usa las credenciales de `.env` solo para leer `socialapp`; la contrase?a que se teclea se asigna directamente a la conexi?n Django de destino.

Para importar y generar el respaldo, ejecutar desde una terminal interactiva. La contraseña de `postgres` local se solicita sin eco. Usar una carpeta de respaldo fuera del repositorio a la que tenga acceso el operador.

```powershell
.\venv\Scripts\python.exe -B scripts/build_staging_catalog_seed.py --local-dotenv-source --prompt-password --backup-dir 'C:\dev\reccool-seed-backups'
```

El importador comprueba columnas y tipos completos, nulabilidad, PK, FK y reglas de unicidad. Exige `core.0080` y se detiene con tablas no previstas o usuarios ajenos a la semilla. Selecciona 650 películas y 350 series por género principal, década y cuartil de votos dentro del catálogo elegible. Exige título inglés, imagen, sinopsis e ID TMDb, y prioriza metadatos útiles para búsquedas dentro de cada estrato. Al volver a ejecutarlo con la misma selección se verifican las filas y el autor sin insertar duplicados. Si la muestra cambió desde una importación previa, usar una nueva base autorizada o revisar la discrepancia. El importador nunca reemplaza el contenido existente.

El catálogo conserva los IDs y campos de origen, salvo el autor y el vector de búsqueda. El autor se resuelve por `username=Admin` y, si hace falta, Django crea una cuenta local sin contraseña utilizable ni privilegios. PostgreSQL recalcula el vector con el trigger del esquema migrado. Las referencias a medios quedan como texto. No se copian usuarios del origen ni actividad.

El comando guarda un archivo custom con esquema y datos, sin ACL ni propietarios. Usa una base local de ensayo con nombre `reccool_seed_restore_<sufijo>`, creada para comprobar la restauración. Compara los metadatos restaurados con la muestra, verifica los IDs y autor, lista la cantidad de migraciones por app y mide `pg_database_size`. Solo publica `reccool_staging_seed.dump` si pasa la prueba. Conserva la base de ensayo para inspección. Un proceso interrumpido puede dejar un archivo `.partial`; el respaldo final nunca se sobrescribe. Usar otra carpeta para una nueva versión.

## Renovación futura en Render

1. Crear una PostgreSQL Free con PostgreSQL 18 para la nueva semilla. Confirmar el nombre de la base, el usuario y el hostname asignados en su pantalla **Connect**. Usar credenciales nuevas y guardar el servicio Preview apartado hasta terminar la validación. Render documenta un límite de 1 GB y vencimiento a los 30 días para la base Free. [Plan gratuito](https://render.com/docs/free) · [Crear y conectar PostgreSQL](https://render.com/docs/postgresql-creating-connecting)
2. Desde una terminal con los clientes PostgreSQL 18, definir `$seedHost`, `$seedDb`, `$seedRole` y `$seedDump` con los datos de la **nueva** instancia y el archivo local. Fijar `$env:PGSSLMODE = 'require'` y eliminar de esa terminal temporal sobreescrituras de destino como `PGHOSTADDR`, `PGSERVICE` y `PGOPTIONS`. Usar el hostname externo de staging y dejar que las herramientas pidan la contraseña o usar `pgpass`. Confirmar que ningún dato provenga del servicio de producción. Conectar con `psql` y revisar que `SELECT current_database(), current_user, version();` coincida con los datos de staging y que el esquema `public` esté vacío.
3. Restaurar el respaldo **completo** sin opciones de borrado. El respaldo contiene la cuenta local sin contraseña utilizable y las referencias a su ID. La restauración completa incluye la fila de usuario necesaria para validar la FK.

```powershell
pg_restore --host $seedHost --port 5432 --username $seedRole --dbname $seedDb --password --no-owner --no-privileges --single-transaction --exit-on-error $seedDump
if ($LASTEXITCODE -ne 0) { throw 'La restauración falló. Mantener Preview aislado.' }
psql --host $seedHost --port 5432 --username $seedRole --dbname $seedDb --password -X -v ON_ERROR_STOP=1 -v seed_db=$seedDb -v seed_role=$seedRole
```

4. En esa sesión de `psql`, ejecutar el bloque siguiente. Crea o identifica `catalog_import`, asigna películas usando su ID real e informa las filas afectadas. En una primera restauración se esperan 1.000 reasignaciones. Al repetir, se esperan cero. El usuario `Admin` se conserva.

```sql
BEGIN;
SELECT set_config('reccool.expected_database', :'seed_db', true),
       set_config('reccool.expected_role', :'seed_role', true);
DO $$
DECLARE
    imported_by integer;
    affected integer;
BEGIN
    IF current_database() <> current_setting('reccool.expected_database')
       OR current_user <> current_setting('reccool.expected_role') THEN
        RAISE EXCEPTION 'Destino inesperado';
    END IF;
    LOCK TABLE public.core_movie IN SHARE ROW EXCLUSIVE MODE;
    IF (SELECT count(*) FROM public.core_movie) <> 1000
       OR EXISTS (
           SELECT 1 FROM public.core_movie m LEFT JOIN public.auth_user u ON u.id = m.author_id
           WHERE u.username IS NULL OR u.username NOT IN ('Admin', 'catalog_import')
       ) THEN
        RAISE EXCEPTION 'Catálogo o autores inesperados';
    END IF;
    INSERT INTO public.auth_user
        (username, password, is_staff, is_superuser, is_active, first_name, last_name, email, date_joined)
    VALUES ('catalog_import', '!', false, false, true, '', '', '', now())
    ON CONFLICT (username) DO NOTHING;
    SELECT id INTO STRICT imported_by FROM public.auth_user WHERE username = 'catalog_import';
    UPDATE public.core_movie SET author_id = imported_by WHERE author_id IS DISTINCT FROM imported_by;
    GET DIAGNOSTICS affected = ROW_COUNT;
    IF EXISTS (SELECT 1 FROM public.core_movie WHERE author_id IS DISTINCT FROM imported_by) THEN
        RAISE EXCEPTION 'Quedaron películas con autor incorrecto';
    END IF;
    RAISE NOTICE 'Películas y series reasignadas: %', affected;
END $$;
SET CONSTRAINTS ALL IMMEDIATE;
SELECT type, count(*) FROM public.core_movie GROUP BY type;
SELECT pg_database_size(current_database()) AS bytes;
COMMIT;
```

5. Confirmar 650 películas y 350 series, 1.000 títulos de `catalog_import`, cero autores nulos o huérfanos, y `core.0080_video_comment_storage` en `django_migrations`. Si después se autoriza eliminar `Admin`, comprobar todas sus referencias antes de hacerlo. La importación y este procedimiento no eliminan cuentas.
6. Con el código de backend de staging, usar temporalmente la URL **de la nueva base Preview** para ejecutar primero `manage.py migrate --plan` y después las migraciones posteriores que correspondan. Verificar `showmigrations`, recuentos, autores y búsquedas por títulos, año, dirección y reparto.
7. Solo después, configurar el `DATABASE_URL` interno de la nueva base en `reccool-backend-preview`. Revisar que los grupos de variables heredadas, configuración de arranque y comandos de migración de Preview no contengan credenciales ni hosts de producción. Mantener separadas sus credenciales y restringir el acceso de red a producción donde aplique. Reactivar Preview de forma controlada y verificar el catálogo en la aplicación.

Referencia para la restauración externa y las opciones de TLS. [Restaurar PostgreSQL en Render](https://render.com/docs/postgresql-backups) · [URLs internas y externas](https://render.com/tutorials/postgres-on-render/connection-strings)

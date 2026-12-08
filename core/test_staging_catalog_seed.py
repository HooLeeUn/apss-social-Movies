import os
import sys
from types import SimpleNamespace
from unittest import TestCase as UnitTestCase
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase

from core.models import Movie
from scripts import build_staging_catalog_seed as seed


class StagingCatalogImportTests(TestCase):
    def test_import_preserves_id_searchable_fields_and_is_idempotent(self):
        movie = Movie.objects.create(
            id=91501, title_english="The Northern Light", title_spanish="La luz del norte",
            synopsis="A journey north.", image="https://example.test/image.jpg",
            type=Movie.MOVIE, genre="Drama", release_year=2020, tmdb_id=11222,
            director="Ana Pérez", cast_members="Eli Santos",
        )
        with connection.connection.cursor() as cursor:
            source_schema = seed.schema(cursor)
            fields = [name for name, *_ in source_schema[0] if name not in {"author_id", "search_vector"}]
            cursor.execute(
                "SELECT " + ", ".join(connection.ops.quote_name(name) for name in fields)
                + " FROM public.core_movie WHERE id = %s", (movie.pk,),
            )
            rows = cursor.fetchall()
        movie.delete()

        with patch.object(seed, "DESTINATION", connection.settings_dict["NAME"]):
            seed.write_catalog(source_schema, fields, rows, [91501])
            seed.write_catalog(source_schema, fields, rows, [91501])

        admin = get_user_model().objects.get(username="Admin")
        self.assertFalse(admin.has_usable_password())
        self.assertFalse(admin.is_staff)
        self.assertFalse(admin.is_superuser)
        imported = Movie.objects.get(pk=91501, author=admin, tmdb_id=11222, release_year=2020)
        self.assertIn("perez", imported.search_vector)
        self.assertEqual(imported.title_spanish, "La luz del norte")

    def test_refuses_an_unexpected_account_before_writing(self):
        get_user_model().objects.create_user(username="unexpected")
        with connection.connection.cursor() as cursor:
            source_schema = seed.schema(cursor)
        with patch.object(seed, "DESTINATION", connection.settings_dict["NAME"]):
            with self.assertRaisesRegex(RuntimeError, "usuarios distintos de Admin"):
                seed.write_catalog(source_schema, [], [], [])
        self.assertFalse(Movie.objects.exists())
        self.assertFalse(get_user_model().objects.filter(username="Admin").exists())


class StagingCatalogConfigurationTests(UnitTestCase):
    def test_prompt_password_overrides_inherited_connection_before_django_setup(self):
        settings = SimpleNamespace(configured=False)
        password = "  new#p@ss:'\\word  "
        inherited = {"DATABASE_URL": "inherited-url", "DB_PASSWORD": "old-password",
                     "DB_NAME": "socialapp", "DB_HOST": "inherited-host"}

        def check_setup():
            database = settings.DATABASES["default"]
            self.assertEqual(database["PASSWORD"], password)
            self.assertEqual((database["NAME"], database["HOST"], database["PORT"], database["USER"]),
                             ("reccool_staging_seed", "127.0.0.1", 5432, "postgres"))
            self.assertFalse(os.environ["DATABASE_URL"].strip())
            self.assertEqual(os.environ["DB_PASSWORD"], "")
            self.assertEqual(os.environ["PYTHON_DOTENV_DISABLED"], "1")

        with patch.dict(os.environ, inherited), patch.object(sys, "path", sys.path.copy()):
            with patch("django.conf.settings", settings), patch("django.setup", side_effect=check_setup) as setup:
                seed.configure_destination(password)
        setup.assert_called_once()

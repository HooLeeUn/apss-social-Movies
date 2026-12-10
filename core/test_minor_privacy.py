from datetime import date
from unittest.mock import patch

from django.contrib import admin
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.exceptions import ValidationError
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import RequestFactory, TestCase, override_settings
from django.urls import reverse
from rest_framework.test import APIClient

from .models import Follow, Friendship, Movie, PendingUserRegistration, Profile, VideoComment


@override_settings(
    EMAIL_BACKEND="django.core.mail.backends.locmem.EmailBackend",
    PASSWORD_HASHERS=["django.contrib.auth.hashers.MD5PasswordHasher"],
    FRONTEND_BASE_URL="http://localhost:3000",
)
class MinorPrivacyTests(TestCase):
    def setUp(self):
        cache.clear()
        self.client = APIClient()
        self.user_model = get_user_model()
        self.clock = self.enterContext(patch("core.models.date"))
        self.clock.today.return_value = date(2026, 3, 1)

    def registration_payload(self, birth_date, username="reccool-user"):
        return {
            "username": username,
            "email": f"{username}@example.com",
            "first_name": "Test",
            "last_name": "User",
            "password": "strongpass123",
            "password_confirmation": "strongpass123",
            "birth_date": birth_date,
            "accept_terms": True,
            "terms_version": "test-v1",
        }

    def confirm(self, pending):
        return self.client.get(reverse("register-confirm-email", kwargs={"token": pending.token}))

    def profile_for(self, birth_date=date(2010, 3, 1)):
        user = self.user_model.objects.create_user(username="minor-user")
        profile = user.profile
        profile.birth_date = birth_date
        profile.birth_date_locked = True
        profile.save(update_fields=["birth_date", "birth_date_locked"])
        return profile

    def assert_private(self, profile):
        profile.refresh_from_db()
        for field, value in Profile.MINOR_PRIVACY.items():
            self.assertEqual(getattr(profile, field), value, field)

    def test_registration_and_confirmation_for_13_15_17_and_adult(self):
        for age in (13, 15, 17, 18, 30):
            with self.subTest(age=age):
                username = f"test-age-{age}"
                birth_date = date(2026 - age, 3, 1)
                response = self.client.post(
                    reverse("register"),
                    self.registration_payload(birth_date.isoformat(), username),
                    format="json",
                )
                self.assertEqual(response.status_code, 201, response.data)
                self.assertFalse(self.user_model.objects.filter(username=username).exists())
                pending = PendingUserRegistration.objects.get(username=username)
                self.assertEqual(self.confirm(pending)["Location"], "http://localhost:3000/login?verified=1")
                profile = Profile.objects.get(user__username=username)
                self.assertEqual(profile.birth_date, birth_date)
                self.assertTrue(profile.birth_date_locked)
                if age < 18:
                    self.assert_private(profile)
                else:
                    self.assertEqual(profile.visibility, Profile.Visibility.PUBLIC)
                    self.assertTrue(profile.is_public)
                    self.assertTrue(profile.birth_date_visible)
                    self.assertTrue(profile.gender_identity_visible)

    def test_registration_requires_a_valid_birth_date_and_thirteenth_birthday(self):
        for value in (None, "2013-03-02", "2026-03-02", "2013-02-29", "invalid"):
            with self.subTest(value=value):
                payload = self.registration_payload(value)
                if value is None:
                    del payload["birth_date"]
                response = self.client.post(reverse("register"), payload, format="json")
                self.assertEqual(response.status_code, 400)
                self.assertIn("birth_date", response.data)
        self.assertFalse(PendingUserRegistration.objects.exists())

    def test_confirmation_rejects_invalid_pending_birth_date(self):
        response = self.client.post(
            reverse("register"), self.registration_payload("2013-03-01"), format="json",
        )
        self.assertEqual(response.status_code, 201)
        pending = PendingUserRegistration.objects.get()
        PendingUserRegistration.objects.filter(pk=pending.pk).update(birth_date=date(2014, 3, 1))
        self.assertEqual(self.confirm(pending)["Location"], "http://localhost:3000/login?verified=expired")
        self.assertFalse(self.user_model.objects.filter(username=pending.username).exists())

    def test_protected_fields_across_profile_endpoints_and_normal_updates(self):
        profile = self.profile_for()
        self.client.force_authenticate(profile.user)
        fields = {
            "is_public": "me",
            "visibility": "profile-privacy",
            "birth_date_visible": "me-personal-data",
            "gender_identity_visible": "me-personal-data",
        }
        for route in {"me", "me-personal-data", "profile-privacy"}:
            for field, writable_route in fields.items():
                with self.subTest(route=route, field=field):
                    value = Profile.Visibility.PUBLIC if field == "visibility" else True
                    response = self.client.patch(reverse(route), {field: value}, format="json")
                    if route == writable_route:
                        self.assertEqual(response.status_code, 400, response.data)
                        self.assertIn(field, response.data)
                    else:
                        self.assertEqual(response.status_code, 200, response.data)
                    self.assert_private(profile)

        self.assertEqual(
            self.client.patch(reverse("me"), {"bio": "My bio", "country": "MX"}, format="json").status_code,
            200,
        )
        personal = self.client.patch(
            reverse("me-personal-data"),
            {"first_name": "New name", "gender_identity": Profile.GenderIdentity.FEMALE},
            format="json",
        )
        self.assertEqual(personal.status_code, 200, personal.data)
        self.assert_private(profile)
        self.assertEqual(profile.bio, "My bio")
        self.assertEqual(profile.streaming_country, "MX")
        self.assertEqual(personal.data["first_name"], "New name")
        self.assertEqual(profile.gender_identity, Profile.GenderIdentity.FEMALE)

    def test_leap_day_birthday_unlocks_controls_on_march_first_without_publishing(self):
        self.clock.today.return_value = date(2026, 2, 28)
        profile = self.profile_for(date(2008, 2, 29))
        self.client.force_authenticate(profile.user)
        personal_url = reverse("me-personal-data")
        self.assertEqual(self.client.get(personal_url).data["age"], 17)
        self.assertEqual(self.client.patch(reverse("me"), {"is_public": True}, format="json").status_code, 400)

        self.clock.today.return_value = date(2026, 3, 1)
        self.assertEqual(self.client.get(personal_url).data["age"], 18)
        self.assert_private(profile)
        self.assertEqual(
            self.client.patch(reverse("me"), {"is_public": True}, format="json").status_code, 200,
        )
        self.assertEqual(
            self.client.patch(
                reverse("profile-privacy"), {"visibility": Profile.Visibility.PUBLIC}, format="json",
            ).status_code, 200,
        )
        response = self.client.patch(
            personal_url, {"birth_date_visible": True, "gender_identity_visible": True}, format="json",
        )
        self.assertEqual(response.status_code, 200, response.data)
        profile.refresh_from_db()
        self.assertTrue(profile.is_public)
        self.assertTrue(profile.birth_date_visible)
        self.assertTrue(profile.gender_identity_visible)

    def test_private_profile_and_personal_signals_use_existing_audience(self):
        profile = self.profile_for()
        profile.gender_identity = Profile.GenderIdentity.FEMALE
        profile.save(update_fields=["gender_identity"])
        viewer = self.user_model.objects.create_user(username="viewer")
        self.client.force_authenticate(viewer)
        url = reverse("user-profile", kwargs={"username": profile.user.username})
        response = self.client.get(url)
        self.assertFalse(response.data["can_view_full_profile"])
        self.assertEqual(response.data["visibility"], Profile.Visibility.PRIVATE)
        self.assertNotIn("age", response.data)
        self.assertNotIn("gender_identity", response.data)

        Friendship.objects.create(
            requester=viewer, user1=profile.user, user2=viewer, status=Friendship.STATUS_ACCEPTED,
        )
        response = self.client.get(url)
        self.assertTrue(response.data["can_view_full_profile"])
        self.assertIsNone(response.data["age"])
        self.assertIsNone(response.data["gender_identity"])
        self.client.force_authenticate(profile.user)
        personal = self.client.get(reverse("me-personal-data"))
        self.assertEqual(personal.data["age"], 16)
        self.assertEqual(personal.data["gender_identity"], Profile.GenderIdentity.FEMALE)

    def test_privacy_enforcement_preserves_followers_and_friendships(self):
        profile = self.profile_for()
        peer = self.user_model.objects.create_user(username="peer")
        # Create the relationship while the stored profile is public.
        Profile.objects.filter(pk=profile.pk).update(visibility=Profile.Visibility.PUBLIC)
        follower = Follow.objects.create(follower=peer, following_id=profile.user_id)
        following = Follow.objects.create(follower=profile.user, following=peer)
        friendship = Friendship.objects.create(
            requester=peer, user1=profile.user, user2=peer, status=Friendship.STATUS_ACCEPTED,
        )
        self.client.force_authenticate(profile.user)
        response = self.client.patch(
            reverse("profile-privacy"), {"visibility": Profile.Visibility.PRIVATE}, format="json",
        )
        self.assertEqual(response.status_code, 200, response.data)
        self.assert_private(profile)
        self.assertTrue(Follow.objects.filter(pk=follower.pk).exists())
        self.assertTrue(Follow.objects.filter(pk=following.pk).exists())
        self.assertTrue(Friendship.objects.filter(pk=friendship.pk).exists())

    @override_settings(REACTION_VIDEO_UPLOADS_ENABLED=True)
    def test_minor_can_use_social_endpoints(self):
        profile = self.profile_for()
        peer = self.user_model.objects.create_user(username="peer")
        movie = Movie.objects.create(
            author=peer, title_english="Social test movie", type=Movie.MOVIE,
        )
        self.client.force_authenticate(profile.user)
        movie_args = {"pk": movie.pk}
        self.assertEqual(
            self.client.post(reverse("movie-comments", kwargs=movie_args), {"body": "A review"}, format="json").status_code,
            201,
        )
        self.assertEqual(
            self.client.put(reverse("movie-rating", kwargs=movie_args), {"score": 8}, format="json").status_code,
            200,
        )
        for route in ("movie-list-toggle", "movie-recommendation-toggle"):
            self.assertEqual(self.client.post(reverse(route, kwargs=movie_args)).status_code, 200)
        self.assertEqual(
            self.client.post(reverse("user-friend-request", kwargs={"username": peer.username})).status_code,
            201,
        )
        self.client.post(reverse("user-follow", kwargs={"username": peer.username}))
        self.assertTrue(Follow.objects.filter(follower=profile.user, following=peer).exists())

        video_field = VideoComment._meta.get_field("video")
        metadata = {"duration_seconds": 5, "mime_type": "video/mp4", "file_size": 10}
        with (
            patch("core.views.validate_video_upload", return_value=metadata),
            patch.object(video_field.storage, "save", return_value="movie-videos/test.mp4"),
        ):
            response = self.client.post(
                reverse("movie-video-comments", kwargs=movie_args),
                {"video": SimpleUploadedFile("test.mp4", b"test video", content_type="video/mp4")},
                format="multipart",
            )
        self.assertEqual(response.status_code, 201, response.data)
        self.assertTrue(VideoComment.objects.filter(user=profile.user, movie=movie).exists())

    def test_locked_birth_date_cannot_be_replaced_cleared_or_unlocked(self):
        profile = self.profile_for()
        self.client.force_authenticate(profile.user)
        for value in ("1990-03-01", None):
            response = self.client.patch(
                reverse("me-personal-data"), {"birth_date": value}, format="json",
            )
            self.assertEqual(response.status_code, 400, response.data)
            self.assertIn("birth_date", response.data)
        profile.birth_date_locked = False
        with self.assertRaises(ValidationError):
            profile.save(update_fields=["birth_date_locked"])
        profile.birth_date = date(1990, 3, 1)
        with self.assertRaises(ValidationError):
            profile.save(update_fields=["birth_date"])
        profile.refresh_from_db()
        self.assertTrue(profile.birth_date_locked)
        self.assertEqual(profile.birth_date, date(2010, 3, 1))

    def test_admin_respects_locked_fields_and_model_enforces_partial_saves(self):
        profile = self.profile_for()
        editor = admin.site.get_model_admin(Profile)
        request = RequestFactory().get("/")
        request.user = self.user_model.objects.create_superuser(username="admin")
        readonly = editor.get_readonly_fields(request, profile)
        self.assertIn("birth_date", readonly)
        self.assertIn("birth_date_locked", readonly)
        self.assertTrue(set(Profile.MINOR_PRIVACY).issubset(readonly))
        self.assertIn(str(profile), editor.get_deleted_objects([profile], request)[3])
        profile.is_public = True
        profile.visibility = Profile.Visibility.PUBLIC
        profile.birth_date_visible = True
        profile.gender_identity_visible = True
        profile.save(update_fields=Profile.MINOR_PRIVACY)
        self.assert_private(profile)

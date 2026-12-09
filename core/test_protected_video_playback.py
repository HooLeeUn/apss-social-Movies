from io import BytesIO
from unittest.mock import patch

from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.files.storage import storages
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase
from django.urls import reverse
from rest_framework.authtoken.models import Token

from core.models import Follow, Friendship, Movie, Profile, UserNotification, UserVisibilityBlock, VideoComment, VideoCommentReaction

DATA = bytes(range(100))


class ProtectedVideoTests(TestCase):
    def setUp(self):
        storage = self.settings(PROTECTED_REACTION_VIDEOS=True, STORAGES={
            **settings.STORAGES,
            "reaction_videos": {
                "BACKEND": "django.core.files.storage.InMemoryStorage",
            },
        })
        storage.enable()
        self.addCleanup(storage.disable)
        self.owner = get_user_model().objects.create_user("protected-owner")
        self.viewer = get_user_model().objects.create_user("protected-viewer")
        self.movie = Movie.objects.create(author=self.owner, title_english="Protected", type=Movie.MOVIE)
        self.video = VideoComment.objects.create(
            user=self.owner, movie=self.movie, video=SimpleUploadedFile("video.mp4", DATA),
            duration_seconds=1, mime_type="video/mp4", file_size=len(DATA),
        )
        self.url = reverse("reaction-playback-content", args=[self.video.id])
        self.profile_url = reverse("user-video-reactions", args=[self.owner.username])
        self.movie_url = reverse("movie-video-comments", args=[self.movie.id])

    def private_profile(self):
        Profile.objects.filter(user=self.owner).update(visibility=Profile.Visibility.PRIVATE, is_public=False)

    def grant(self, user):
        token, _ = Token.objects.get_or_create(user=user)
        response = self.client.post(reverse("reaction-playback-grant"), HTTP_AUTHORIZATION=f"Token {token.key}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["max_age"], 300)
        self.assertNotIn(token.key, response.data["grant"])
        return {"HTTP_X_REACTION_PLAYBACK_GRANT": response.data["grant"]}

    def read(self, response):
        return b"".join(response.streaming_content)

    def test_public_get_head_and_seek(self):
        response = self.client.get(self.url)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.read(response), DATA)
        self.assertIn("no-store", response["Cache-Control"])
        head = self.client.head(self.url, HTTP_RANGE="bytes=0-0")
        self.assertEqual(head.status_code, 200)
        self.assertEqual(head["Content-Length"], "100")
        self.assertEqual(head.content, b"")
        self.assertEqual(head["Accept-Ranges"], "bytes")
        for header, content_range, expected in [
            ("bytes=20-29", "bytes 20-29/100", DATA[20:30]),
            ("bytes=95-", "bytes 95-99/100", DATA[95:]),
            ("bytes=-5", "bytes 95-99/100", DATA[-5:]),
        ]:
            with self.subTest(header=header):
                partial = self.client.get(self.url, HTTP_RANGE=header)
                self.assertEqual(partial.status_code, 206)
                self.assertEqual(partial["Content-Range"], content_range)
                self.assertEqual(partial["Content-Length"], str(len(expected)))
                self.assertEqual(self.read(partial), expected)
        invalid = self.client.get(self.url, HTTP_RANGE="bytes=100-")
        self.assertEqual(invalid.status_code, 416)
        self.assertEqual(invalid["Content-Range"], "bytes */100")

    @patch("core.video_playback_views.storages")
    def test_r2_reads_only_the_requested_range(self, storage_registry):
        storage = storage_registry.__getitem__.return_value
        storage.size.return_value = len(DATA)
        origin_object = storage.bucket.Object.return_value
        source = BytesIO(DATA[4:8])
        origin_object.get.return_value = {"Body": source}

        response = self.client.get(self.url, HTTP_RANGE="bytes=4-7")
        self.assertEqual(response.status_code, 206)
        self.assertEqual(self.read(response), DATA[4:8])
        self.assertTrue(source.closed)
        storage.bucket.Object.assert_called_once_with(self.video.video.name)
        origin_object.get.assert_called_once_with(Range="bytes=4-7")
        storage.open.assert_not_called()

    @patch("core.video_playback_views.storages")
    def test_denied_requests_never_reach_the_storage_origin(self, storage_registry):
        grant = self.grant(self.viewer)
        self.private_profile()
        self.assertEqual(self.client.get(self.url, HTTP_RANGE="bytes=0-1", **grant).status_code, 404)
        owner_grant = self.grant(self.owner)
        VideoComment.objects.filter(pk=self.video.pk).update(is_hidden=True)
        hidden = self.client.head(self.url, **owner_grant)
        self.assertEqual(hidden.status_code, 404)
        self.assertIn("no-store", hidden["Cache-Control"])
        storage_registry.__getitem__.assert_not_called()

    def test_private_owner_friend_and_bilateral_restrictions(self):
        self.private_profile()
        Follow.objects.create(follower=self.viewer, following=self.owner)
        self.assertEqual(self.client.get(self.url).status_code, 404)
        self.assertEqual(self.client.post(reverse("reaction-playback-grant")).status_code, 401)
        self.assertEqual(self.client.head(self.url, **self.grant(self.owner)).status_code, 200)
        viewer_grant = self.grant(self.viewer)
        self.assertEqual(self.client.head(self.url, **viewer_grant).status_code, 404)
        self.client.force_login(self.viewer)
        self.assertEqual(self.client.get(self.movie_url).json()["results"], [])
        self.assertEqual(self.client.get(reverse("following-video-reactions")).json()["results"], [])
        self.assertEqual(self.client.get(self.profile_url).status_code, 403)
        Friendship.objects.create(
            user1=self.owner, user2=self.viewer, requester=self.owner, status=Friendship.STATUS_ACCEPTED,
        )
        self.assertEqual(self.client.head(self.url, **viewer_grant).status_code, 200)
        self.assertEqual(self.client.get(self.movie_url).json()["results"][0]["video_url"], self.url)
        self.assertEqual(self.client.get(self.profile_url).json()["results"][0]["video_url"], self.url)
        self.assertEqual(self.client.get(reverse("following-video-reactions")).json()["results"][0]["video_url"], self.url)
        for owner, blocked in [(self.owner, self.viewer), (self.viewer, self.owner)]:
            restriction = UserVisibilityBlock.objects.create(owner=owner, blocked_user=blocked)
            self.assertEqual(self.client.head(self.url, **viewer_grant).status_code, 404)
            restriction.delete()

    def test_expiration_token_revocation_and_moderation(self):
        with patch("django.core.signing.time.time", return_value=1000):
            grant = self.grant(self.owner)
        with patch("django.core.signing.time.time", return_value=1301):
            self.assertEqual(self.client.head(self.url, **grant).status_code, 401)
        grant = self.grant(self.owner)
        self.assertEqual(self.client.head(self.url, **grant).status_code, 200)
        VideoComment.objects.filter(pk=self.video.pk).update(is_hidden=True)
        self.assertEqual(self.client.get(self.url, HTTP_RANGE="bytes=0-1", **grant).status_code, 404)
        self.assertEqual(self.client.head(self.url).status_code, 404)
        Token.objects.filter(user=self.owner).delete()
        self.assertEqual(self.client.head(self.url, **grant).status_code, 401)

    @patch("core.views.validate_video_upload")
    def test_disabled_upload_rejects_post_before_validation_or_storage(self, validate):
        self.client.force_login(self.owner)
        count = VideoComment.objects.count()
        for protected in (False, True):
            with self.subTest(protected=protected), self.settings(
                PROTECTED_REACTION_VIDEOS=protected, REACTION_VIDEO_UPLOADS_ENABLED=False,
            ), patch.object(storages["default"], "save") as public_save, patch.object(
                storages["reaction_videos"], "save",
            ) as private_save:
                response = self.client.post(self.movie_url, {"video": SimpleUploadedFile("new.mp4", DATA)})
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.json()["code"], "reaction_video_uploads_disabled")
                self.assertIsInstance(response.json()["detail"], str)
                public_save.assert_not_called()
                private_save.assert_not_called()
        validate.assert_not_called()
        self.assertEqual(VideoComment.objects.count(), count)

    def test_admin_denies_add_and_ignores_replacement_while_preserving_moderation(self):
        self.owner.is_staff = self.owner.is_superuser = True
        self.owner.save(update_fields=["is_staff", "is_superuser"])
        self.client.force_login(self.owner)
        legacy = VideoComment.objects.create(
            user=self.owner, movie=self.movie, video="video_comments/legacy.mp4",
            duration_seconds=1, mime_type="video/mp4", file_size=1,
        )
        add_url = reverse("admin:core_videocomment_add")
        change_url = reverse("admin:core_videocomment_change", args=[legacy.pk])
        with self.settings(PROTECTED_REACTION_VIDEOS=False, REACTION_VIDEO_UPLOADS_ENABLED=False), patch.object(
            storages["default"], "save",
        ) as public_save, patch.object(storages["reaction_videos"], "save") as private_save:
            self.assertEqual(self.client.post(add_url, {"video": SimpleUploadedFile("new.mp4", DATA)}).status_code, 403)
            response = self.client.post(change_url, {
                "video": SimpleUploadedFile("replacement.mp4", DATA), "is_hidden": "on",
            })
            self.assertEqual(response.status_code, 302)
            public_save.assert_not_called()
            private_save.assert_not_called()
        legacy.refresh_from_db()
        self.assertTrue(legacy.is_hidden)
        self.assertEqual(legacy.video.name, "video_comments/legacy.mp4")
        self.assertEqual(VideoComment.objects.count(), 2)

    @patch("core.views.validate_video_upload")
    def test_legacy_upload_and_playback_contract_with_uploads_enabled(self, validate):
        validate.return_value = {"duration_seconds": 1, "mime_type": "video/mp4", "file_size": len(DATA)}
        self.client.force_login(self.owner)
        with self.settings(PROTECTED_REACTION_VIDEOS=False, REACTION_VIDEO_UPLOADS_ENABLED=True):
            with patch.object(storages["default"], "save", return_value="video_comments/new.mp4") as public_save:
                response = self.client.post(self.movie_url, {"video": SimpleUploadedFile("new.mp4", DATA)})
            self.assertEqual(response.status_code, 201)
            public_save.assert_called_once()
            self.assertTrue(response.json()["video_url"].endswith("/video_comments/new.mp4"))
            self.assertEqual(self.client.get(self.movie_url).json()["results"][0]["id"], response.json()["id"])
            for method in (self.client.get, self.client.head):
                self.assertEqual(method(self.url, HTTP_RANGE="bytes=0-1").status_code, 404)

    @patch("core.views.validate_video_upload")
    def test_upload_endpoint_writes_to_private_storage(self, validate):
        validate.return_value = {"duration_seconds": 1, "mime_type": "video/mp4", "file_size": len(DATA)}
        self.client.force_login(self.owner)
        with self.settings(REACTION_VIDEO_UPLOADS_ENABLED=True), patch.object(storages["default"], "save") as public_save:
            response = self.client.post(self.movie_url, {"video": SimpleUploadedFile("new.mp4", DATA)})
        public_save.assert_not_called()
        self.assertEqual(response.status_code, 201)
        video = VideoComment.objects.get(pk=response.json()["id"])
        self.assertTrue(video.video.name.startswith("protected_video_comments/"))
        self.assertEqual(response.json()["video_url"], reverse("reaction-playback-content", args=[video.pk]))
        self.assertTrue(video.video.storage.exists(video.video.name))

    def test_protected_objects_have_no_storage_url_and_legacy_is_excluded(self):
        self.assertTrue(self.video.video.name.startswith("protected_video_comments/"))
        with self.assertRaises(NotImplementedError):
            self.video.video.url
        legacy = VideoComment.objects.create(
            user=self.owner, movie=self.movie, video="video_comments/legacy.mp4",
            duration_seconds=1, mime_type="video/mp4", file_size=1,
        )
        response = self.client.get(self.movie_url)
        self.assertEqual(response.json()["results"][0]["video_url"], self.url)
        self.assertNotIn("legacy.mp4", response.content.decode())
        self.assertNotIn(self.video.video.name, response.content.decode())
        self.assertEqual(self.client.head(reverse("reaction-playback-content", args=[legacy.pk])).status_code, 404)

    def test_hidden_video_is_absent_from_feed_and_notifications(self):
        VideoCommentReaction.objects.create(video_comment=self.video, user=self.viewer, reaction_type="like")
        UserNotification.objects.create(
            video_comment=self.video, recipient=self.owner, actor=self.viewer, movie=self.movie,
            type=UserNotification.TYPE_VIDEO_COMMENT_REACTION, target_tab=UserNotification.TARGET_ACTIVITY, reaction_type="like",
        )
        self.client.force_login(self.owner)
        activity = reverse("profile-feed-activity")
        notifications = reverse("me-notifications")
        before = self.client.get(activity, {"scope": "me"})
        notice_before = self.client.get(notifications)
        self.assertEqual(before.status_code, 200)
        self.assertEqual(notice_before.status_code, 200)
        self.assertContains(before, f'"video_comment_id":{self.video.pk}')
        self.assertContains(notice_before, f'"video_comment_id":{self.video.pk}')
        VideoComment.objects.filter(pk=self.video.pk).update(is_hidden=True)
        after = self.client.get(activity, {"scope": "me"})
        notice_after = self.client.get(notifications)
        self.assertNotContains(after, f'"video_comment_id":{self.video.pk}')
        self.assertNotContains(notice_after, f'"video_comment_id":{self.video.pk}')

from django.conf import settings

from .models import VideoComment
from .video_storage import PRIVATE_VIDEO_PREFIX
from .visibility import filter_profile_content_for_viewer


PLAYBACK_PATH = "/api/reaction-playback/"


def playable_video_comments(viewer):
    queryset = filter_profile_content_for_viewer(VideoComment.objects.visible(), viewer)
    if settings.PROTECTED_REACTION_VIDEOS:
        return queryset.filter(video__startswith=PRIVATE_VIDEO_PREFIX)
    return queryset.exclude(video__startswith=PRIVATE_VIDEO_PREFIX)


def video_playback_url(video, request=None):
    if video.is_hidden or not video.video:
        return None
    if video.video.name.startswith(PRIVATE_VIDEO_PREFIX):
        if not settings.PROTECTED_REACTION_VIDEOS:
            return None
        return f"{PLAYBACK_PATH}{video.pk}/"
    if settings.PROTECTED_REACTION_VIDEOS:
        return None
    url = video.video.url
    return request.build_absolute_uri(url) if request else url

import re

from botocore.exceptions import BotoCoreError, ClientError
from django.conf import settings
from django.core import signing
from django.core.files.storage import storages
from django.http import HttpResponse, StreamingHttpResponse
from django.shortcuts import get_object_or_404
from django.utils.decorators import method_decorator
from django.views.decorators.cache import never_cache
from rest_framework.authentication import TokenAuthentication
from rest_framework.authtoken.models import Token
from rest_framework.permissions import AllowAny, IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from .video_playback import playable_video_comments

GRANT_SALT = "reccool.reaction-playback"
GRANT_SECONDS = 300
RANGE_PATTERN = re.compile(r"bytes=([0-9]{0,19})-([0-9]{0,19})", re.IGNORECASE)


def token_version(token):
    return token.created.isoformat()


@method_decorator(never_cache, name="dispatch")
class PlaybackGrantView(APIView):
    authentication_classes = [TokenAuthentication]
    permission_classes = [IsAuthenticated]

    def post(self, request):
        if not settings.PROTECTED_REACTION_VIDEOS:
            return Response(status=404)
        grant = signing.dumps([request.user.pk, token_version(request.auth)], salt=GRANT_SALT)
        return Response({"grant": grant, "max_age": GRANT_SECONDS})


def playback_viewer(request):
    grant = request.headers.get("X-Reaction-Playback-Grant")
    if not grant:
        return request.user
    user_id, version = signing.loads(grant, salt=GRANT_SALT, max_age=GRANT_SECONDS)
    token = Token.objects.select_related("user").filter(user_id=user_id, user__is_active=True).first()
    if token is None or token_version(token) != version:
        raise signing.BadSignature
    return token.user


def byte_span(header, size):
    match = RANGE_PATTERN.fullmatch(header)
    if not match or not size:
        return None
    first, last = match.groups()
    if first:
        start, end = int(first), min(int(last), size - 1) if last else size - 1
        return (start, end) if start <= end else None
    if last and int(last):
        return max(0, size - int(last)), size - 1
    return None


class VideoBody:
    def __init__(self, source, length):
        self.source = source
        self.length = length

    def __iter__(self):
        remaining = self.length
        while remaining:
            chunk = self.source.read(min(remaining, 64 * 1024))
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk

    def close(self):
        self.source.close()


@method_decorator(never_cache, name="dispatch")
class PlaybackContentView(APIView):
    authentication_classes = []
    permission_classes = [AllowAny]

    def get(self, request, pk):
        if not settings.PROTECTED_REACTION_VIDEOS:
            return HttpResponse(status=404)
        try:
            viewer = playback_viewer(request)
        except signing.BadSignature:
            return HttpResponse(status=401)
        video = get_object_or_404(playable_video_comments(viewer), pk=pk)
        try:
            return self.deliver(request, video)
        except FileNotFoundError:
            return HttpResponse(status=404)
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code")
            return HttpResponse(status=404 if code in {"404", "NoSuchKey", "NotFound"} else 502)
        except BotoCoreError:
            return HttpResponse(status=502)

    def deliver(self, request, video):
        storage = storages["reaction_videos"]
        name = video.video.name
        size = storage.size(name)
        # Range applies to GET only. Without an exposed validator, If-Range
        # takes the full response path.
        range_header = request.headers.get("Range")
        partial = request.method == "GET" and range_header and not request.headers.get("If-Range")
        start, end = 0, size - 1
        if partial:
            span = byte_span(range_header, size)
            if span is None:
                return HttpResponse(status=416, headers={
                    "Accept-Ranges": "bytes",
                    "Content-Range": f"bytes */{size}",
                    "Content-Length": "0",
                })
            start, end = span
        length = end - start + 1
        headers = {
            "Accept-Ranges": "bytes",
            "Content-Length": str(length),
            "X-Content-Type-Options": "nosniff",
        }
        if partial:
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        mime = video.mime_type if video.mime_type in {"video/mp4", "video/webm", "video/quicktime"} else "application/octet-stream"
        if request.method == "HEAD":
            return HttpResponse(content_type=mime, headers=headers)
        if hasattr(storage, "bucket"):
            params = {"Range": f"bytes={start}-{end}"} if partial else {}
            source = storage.bucket.Object(name).get(**params)["Body"]
        else:
            source = storage.open(name, "rb")
            if start:
                source.seek(start)
        return StreamingHttpResponse(
            VideoBody(source, length), content_type=mime, headers=headers, status=206 if partial else 200,
        )

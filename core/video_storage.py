from django.core.files.storage import Storage, default_storage, storages

PRIVATE_VIDEO_PREFIX = "protected_video_comments/"


class VideoCommentStorage(Storage):
    def _storage_for(self, name):
        return storages["reaction_videos"] if name.startswith(PRIVATE_VIDEO_PREFIX) else default_storage

    def _save(self, name, content):
        return self._storage_for(name).save(name, content)

    def _open(self, name, mode="rb"):
        return self._storage_for(name).open(name, mode)

    def exists(self, name):
        return self._storage_for(name).exists(name)

    def size(self, name):
        return self._storage_for(name).size(name)

    def delete(self, name):
        self._storage_for(name).delete(name)

    def url(self, name):
        if name.startswith(PRIVATE_VIDEO_PREFIX):
            raise NotImplementedError("Protected videos do not have storage URLs.")
        return default_storage.url(name)


def video_comment_storage():
    return VideoCommentStorage()

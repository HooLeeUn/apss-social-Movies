from django.conf import settings
from django.contrib.auth.models import User
from django.contrib.auth.hashers import make_password
from django.contrib.auth.validators import UnicodeUsernameValidator
from django.db import transaction
from django.db.models import Q
from django.utils import timezone
from rest_framework import serializers
from rest_framework.exceptions import NotFound, PermissionDenied
from rest_framework.validators import UniqueValidator
from .models import (
    AppBranding,
    Comment,
    CommentReaction,
    ContentReport,
    Friendship,
    Movie,
    MovieListItem,
    MovieRecommendationItem,
    PendingUserRegistration,
    calculate_age_from_birth_date,
    normalize_email_address,
    requires_minor_privacy,
    Post,
    UserVisibilityBlock,
    UserDirectorPreference,
    UserGenrePreference,
    UserTasteProfile,
    UserTypePreference,
    WeeklyRecommendationItem,
    VideoComment,
    VideoCommentReaction,
    ContactCategory,
)
from .visibility import are_users_restricted

from .video_playback import PLAYBACK_PATH, video_playback_url

# Importas tus modelos solo si los necesitas aquí.
# OJO: para esta versión no necesitas Avg ni consultas en serializer,
# porque los stats vienen por annotate() desde la vista.
from .models import Follow, Profile


class ContactMessageCreateSerializer(serializers.Serializer):
    category = serializers.ChoiceField(choices=ContactCategory.choices)
    subject = serializers.CharField(max_length=50, trim_whitespace=True)
    message = serializers.CharField(max_length=1500, trim_whitespace=True)

    def validate_subject(self, value):
        if not value:
            raise serializers.ValidationError("This field may not be blank.")
        if "\r" in value or "\n" in value:
            raise serializers.ValidationError("Line breaks are not allowed in the subject.")
        return value

    def validate_message(self, value):
        if not value:
            raise serializers.ValidationError("This field may not be blank.")
        return value


class OnboardingUpdateSerializer(serializers.Serializer):
    tour = serializers.ChoiceField(choices=("feed", "profile_feed", "detail_movie"))
    status = serializers.ChoiceField(choices=Profile.OnboardingStatus.values)
    version = serializers.IntegerField(min_value=1)
    current_step = serializers.IntegerField(min_value=0, allow_null=True, required=False)

    def validate(self, attrs):
        status = attrs["status"]
        current_step = attrs.get("current_step")
        if status == Profile.OnboardingStatus.IN_PROGRESS and current_step is None:
            raise serializers.ValidationError(
                {"current_step": "This field is required while a tour is in progress."}
            )
        if status in (Profile.OnboardingStatus.COMPLETED, Profile.OnboardingStatus.SKIPPED):
            attrs["current_step"] = None
        return attrs


def validate_minor_privacy(birth_date, changes):
    if not requires_minor_privacy(birth_date):
        return
    errors = {
        field: "This option is unavailable for users under 18."
        for field, allowed in Profile.MINOR_PRIVACY.items()
        if field in changes and changes[field] != allowed
    }
    if errors:
        raise serializers.ValidationError(errors)


def cleanup_expired_pending_registrations():
    return PendingUserRegistration.objects.filter(expires_at__lte=timezone.now()).delete()


def active_pending_registrations():
    return PendingUserRegistration.objects.filter(expires_at__gt=timezone.now(), confirmed_at__isnull=True)


def username_is_available(username):
    cleanup_expired_pending_registrations()
    if User.objects.filter(username__iexact=username).exists():
        return False
    return not active_pending_registrations().filter(username__iexact=username).exists()


class AppBrandingSerializer(serializers.ModelSerializer):
    default_logo_url = serializers.SerializerMethodField()
    login_logo_url = serializers.SerializerMethodField()
    signup_logo_url = serializers.SerializerMethodField()
    feed_logo_url = serializers.SerializerMethodField()
    movie_detail_logo_url = serializers.SerializerMethodField()
    profile_feed_logo_url = serializers.SerializerMethodField()
    visited_profile_logo_url = serializers.SerializerMethodField()
    personal_data_logo_url = serializers.SerializerMethodField()
    privacy_security_logo_url = serializers.SerializerMethodField()
    poster_placeholder = serializers.SerializerMethodField()

    class Meta:
        model = AppBranding
        fields = [
            "app_name",
            "default_logo_url",
            "login_logo_url",
            "signup_logo_url",
            "feed_logo_url",
            "movie_detail_logo_url",
            "profile_feed_logo_url",
            "visited_profile_logo_url",
            "personal_data_logo_url",
            "privacy_security_logo_url",
            "poster_placeholder",
            "updated_at",
        ]

    def _absolute_media_url(self, image):
        if not image:
            return None
        request = self.context.get("request")
        image_url = image.url
        return request.build_absolute_uri(image_url) if request else image_url

    def _slot_or_default(self, obj, slot_name):
        slot_logo = getattr(obj, slot_name, None)
        return self._absolute_media_url(slot_logo or obj.default_logo)

    def get_default_logo_url(self, obj):
        return self._absolute_media_url(obj.default_logo)

    def get_login_logo_url(self, obj):
        return self._slot_or_default(obj, "login_logo")

    def get_signup_logo_url(self, obj):
        return self._slot_or_default(obj, "signup_logo")

    def get_feed_logo_url(self, obj):
        return self._slot_or_default(obj, "feed_logo")

    def get_movie_detail_logo_url(self, obj):
        return self._slot_or_default(obj, "movie_detail_logo")

    def get_profile_feed_logo_url(self, obj):
        return self._slot_or_default(obj, "profile_feed_logo")

    def get_visited_profile_logo_url(self, obj):
        return self._slot_or_default(obj, "visited_profile_logo")

    def get_personal_data_logo_url(self, obj):
        return self._slot_or_default(obj, "personal_data_logo")

    def get_privacy_security_logo_url(self, obj):
        return self._slot_or_default(obj, "privacy_security_logo")

    def get_poster_placeholder(self, obj):
        return self._absolute_media_url(obj.poster_placeholder)


class UserProfileSerializer(serializers.ModelSerializer):
    first_name = serializers.CharField(read_only=True)
    last_name = serializers.CharField(read_only=True)
    bio = serializers.CharField(source="profile.bio", read_only=True)
    avatar = serializers.SerializerMethodField()
    age = serializers.SerializerMethodField()
    gender_identity = serializers.SerializerMethodField()
    is_public = serializers.BooleanField(source="profile.is_public", read_only=True)
    visibility = serializers.CharField(source="profile.visibility", read_only=True)

    followers_count = serializers.IntegerField(read_only=True)
    following_count = serializers.IntegerField(read_only=True)
    posts_count = serializers.IntegerField(read_only=True)
    avg_post_rating = serializers.FloatField(read_only=True)
    is_following = serializers.SerializerMethodField()
    friendship_status = serializers.SerializerMethodField()
    friendship_id = serializers.SerializerMethodField()
    can_follow = serializers.SerializerMethodField()
    can_send_friend_request = serializers.SerializerMethodField()
    friend_requests_restricted = serializers.SerializerMethodField()
    is_private_profile = serializers.SerializerMethodField()
    is_restricted_by_visited_user = serializers.SerializerMethodField()
    can_view_full_profile = serializers.SerializerMethodField()
    profile_access = serializers.SerializerMethodField()
    display_name = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = [
            "id", "username",
            "first_name", "last_name",
            "bio", "avatar", "is_public", "visibility",
            "age", "gender_identity",
            "followers_count", "following_count",
            "posts_count", "avg_post_rating",
            "is_following", "friendship_status", "friendship_id",
            "can_follow", "can_send_friend_request",
            "friend_requests_restricted", "is_private_profile", "is_restricted_by_visited_user",
            "display_name", "can_view_full_profile", "profile_access",
        ]
        
    def _get_friendship(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated or obj == request.user:
            return None
        return Friendship.between(request.user, obj).first()

    def get_is_following(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated:
            return False
        return obj.followers.filter(follower=request.user).exists()

    def get_friendship_status(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated:
            return "none"
        if obj == request.user:
            return "self"

        friendship = self._get_friendship(obj)
        if not friendship:
            return "none"
        if friendship.status == Friendship.STATUS_ACCEPTED:
            return "friends"
        if friendship.status == Friendship.STATUS_PENDING:
            return "sent_pending" if friendship.requester_id == request.user.id else "received_pending"
        return "none"

    def get_friendship_id(self, obj):
        friendship = self._get_friendship(obj)
        if friendship and friendship.status == Friendship.STATUS_ACCEPTED:
            return friendship.id
        return None

    def get_can_follow(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated or obj == request.user:
            return False
        profile = obj.profile if hasattr(obj, "profile") else None
        if profile and profile.visibility == Profile.Visibility.PRIVATE:
            return False
        if self.get_is_restricted_by_visited_user(obj):
            return False
        return not Follow.objects.filter(follower=request.user, following=obj).exists()

    def get_can_send_friend_request(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated or obj == request.user:
            return False

        if self.get_is_restricted_by_visited_user(obj):
            return False

        profile = obj.profile if hasattr(obj, "profile") else None
        if profile and profile.friend_requests_restricted:
            return False

        friendship = self._get_friendship(obj)
        if not friendship:
            return True
        return friendship.status in {Friendship.STATUS_REJECTED, Friendship.STATUS_CANCELLED}

    def get_friend_requests_restricted(self, obj):
        profile = obj.profile if hasattr(obj, "profile") else None
        return bool(profile and profile.friend_requests_restricted)

    def get_is_private_profile(self, obj):
        profile = obj.profile if hasattr(obj, "profile") else None
        return bool(profile and profile.visibility == Profile.Visibility.PRIVATE)

    def get_is_restricted_by_visited_user(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated or obj == request.user:
            return False
        return are_users_restricted(obj, request.user)

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None

    def get_age(self, obj):
        profile = getattr(obj, "profile", None)
        if not profile or profile.requires_minor_privacy or not profile.birth_date_visible:
            return None
        return calculate_age_from_birth_date(profile.birth_date)

    def get_gender_identity(self, obj):
        profile = getattr(obj, "profile", None)
        if not profile or profile.requires_minor_privacy or not profile.gender_identity_visible:
            return None
        return profile.gender_identity

    def get_can_view_full_profile(self, obj):
        return bool(self.context.get("can_view_full_profile", True))

    def get_profile_access(self, obj):
        return "full" if self.get_can_view_full_profile(obj) else "restricted"

    def get_display_name(self, obj):
        full_name = f"{(obj.first_name or '').strip()} {(obj.last_name or '').strip()}".strip()
        return full_name or obj.username

    def to_representation(self, instance):
        data = super().to_representation(instance)
        if data["can_view_full_profile"]:
            return data
        return {
            "id": data["id"],
            "username": data["username"],
            "first_name": data["first_name"],
            "last_name": data["last_name"],
            "display_name": data["display_name"],
            "avatar": data["avatar"],
            "is_public": data["is_public"],
            "visibility": data["visibility"],
            "is_following": data["is_following"],
            "friendship_status": data["friendship_status"],
            "friendship_id": data["friendship_id"],
            "can_follow": data["can_follow"],
            "can_send_friend_request": data["can_send_friend_request"],
            "friend_requests_restricted": data["friend_requests_restricted"],
            "is_private_profile": data["is_private_profile"],
            "is_restricted_by_visited_user": data["is_restricted_by_visited_user"],
            "can_view_full_profile": data["can_view_full_profile"],
            "profile_access": data["profile_access"],
        }

class MeSerializer(serializers.ModelSerializer):
    # editable (escribe en Profile)
    email = serializers.EmailField(read_only=True)
    bio = serializers.CharField(source="profile.bio", required=False, allow_blank=True)
    avatar = serializers.ImageField(source="profile.avatar", required=False)
    is_public = serializers.BooleanField(source="profile.is_public", required=False)
    streaming_country = serializers.ChoiceField(
        source="profile.streaming_country",
        choices=Profile.StreamingCountry.choices,
        required=False,
    )
    country = serializers.ChoiceField(
        source="profile.streaming_country",
        choices=Profile.StreamingCountry.choices,
        required=False,
    )
    
    # read-only stats (vienen anotados en la vista)
    followers_count = serializers.IntegerField(read_only=True)
    following_count = serializers.IntegerField(read_only=True)
    posts_count = serializers.IntegerField(read_only=True)
    avg_post_rating = serializers.FloatField(read_only=True)

    class Meta:
        model = User
        fields = [
            "id", "username","email",
            "bio", "avatar", "is_public", "streaming_country", "country",
            "followers_count", "following_count",
            "posts_count", "avg_post_rating",
        ]

    @transaction.atomic
    def update(self, instance, validated_data):
        # Solo actualizamos datos del Profile
        profile_data = validated_data.pop("profile", {})

        # Asegura que existe profile (por si acaso)
        profile, _ = Profile.objects.select_for_update().get_or_create(user=instance)
        validate_minor_privacy(profile.birth_date, profile_data)
        instance.profile = profile

        if "bio" in profile_data:
            profile.bio = profile_data["bio"]

        if "avatar" in profile_data:
            profile.avatar = profile_data["avatar"]

        if "is_public" in profile_data:
            profile.is_public = profile_data["is_public"]
            profile.visibility = Profile.Visibility.PUBLIC if profile.is_public else Profile.Visibility.PRIVATE

        if "streaming_country" in profile_data:
            profile.streaming_country = profile_data["streaming_country"]

        profile.save()
        return instance


class PersonalDataSerializer(serializers.ModelSerializer):
    email = serializers.EmailField(required=False)
    first_name = serializers.CharField(required=False, allow_blank=False)
    last_name = serializers.CharField(required=False, allow_blank=False)
    birth_date = serializers.DateField(source="profile.birth_date", required=False, allow_null=True)
    birth_date_locked = serializers.BooleanField(source="profile.birth_date_locked", read_only=True)
    birth_date_visible = serializers.BooleanField(source="profile.birth_date_visible", required=False)
    gender_identity = serializers.ChoiceField(
        source="profile.gender_identity",
        choices=Profile.GenderIdentity.choices,
        required=False,
        allow_null=True,
    )
    gender_identity_visible = serializers.BooleanField(source="profile.gender_identity_visible", required=False)
    avatar = serializers.ImageField(source="profile.avatar", required=False, allow_null=True)
    age = serializers.SerializerMethodField(read_only=True)

    class Meta:
        model = User
        fields = [
            "first_name",
            "last_name",
            "email",
            "birth_date",
            "age",
            "birth_date_locked",
            "birth_date_visible",
            "gender_identity",
            "gender_identity_visible",
            "avatar",
        ]

    def validate_birth_date(self, value):
        age = calculate_age_from_birth_date(value)
        if age is not None and age < 0:
            raise serializers.ValidationError("Birth date cannot be in the future.")
        if age is not None and age < 13:
            raise serializers.ValidationError("Debes tener al menos 13 años para registrarte.")
        return value

    def validate_email(self, value):
        return normalize_email_address(value)

    def validate(self, attrs):
        profile = getattr(self.instance, "profile", None)
        self.validate_profile_changes(profile, attrs.get("profile", {}))
        return attrs

    @staticmethod
    def validate_profile_changes(profile, changes):
        current_birth_date = profile.birth_date if profile else None
        birth_date = changes.get("birth_date", current_birth_date)
        if profile and profile.birth_date_locked and birth_date != current_birth_date:
            raise serializers.ValidationError(
                {"birth_date": "Birth date is locked and cannot be modified."}
            )
        validate_minor_privacy(birth_date, changes)

    def get_age(self, obj):
        profile = getattr(obj, "profile", None)
        birth_date = getattr(profile, "birth_date", None)
        return calculate_age_from_birth_date(birth_date)

    @transaction.atomic
    def update(self, instance, validated_data):
        profile_data = validated_data.pop("profile", {})
        # The verified address is changed only by the confirmation endpoint.
        validated_data.pop("email", None)
        profile, _ = Profile.objects.select_for_update().get_or_create(user=instance)
        self.validate_profile_changes(profile, profile_data)
        instance.profile = profile

        user_fields_to_update = []
        for field in ["first_name", "last_name"]:
            if field in validated_data:
                setattr(instance, field, validated_data[field])
                user_fields_to_update.append(field)
        if user_fields_to_update:
            instance.save(update_fields=user_fields_to_update)

        if "birth_date" in profile_data and not profile.birth_date_locked:
            profile.birth_date = profile_data["birth_date"]
            if profile.birth_date is not None:
                profile.birth_date_locked = True

        for field in ["birth_date_visible", "gender_identity", "gender_identity_visible", "avatar"]:
            if field in profile_data:
                setattr(profile, field, profile_data[field])

        profile.save()
        return instance


class PrivacySettingsSerializer(serializers.ModelSerializer):
    visibility = serializers.ChoiceField(choices=Profile.Visibility.choices)

    class Meta:
        model = Profile
        fields = ["visibility", "friend_requests_restricted"]

    def validate(self, attrs):
        if self.instance:
            validate_minor_privacy(self.instance.birth_date, attrs)
        current_visibility = self.instance.visibility if self.instance else None
        if self.instance and self.instance.requires_minor_privacy:
            current_visibility = Profile.Visibility.PRIVATE
        next_visibility = attrs.get("visibility", current_visibility)
        requested_friend_requests_restricted = attrs.get("friend_requests_restricted")

        if (
            requested_friend_requests_restricted is True
            and next_visibility != Profile.Visibility.PUBLIC
        ):
            raise serializers.ValidationError({
                "friend_requests_restricted": "Only public profiles can restrict friendship requests."
            })

        return attrs

    def update(self, instance, validated_data):
        visibility = validated_data.get("visibility")
        previous_visibility = instance.visibility
        previous_friend_requests_restricted = instance.friend_requests_restricted

        if visibility is not None:
            instance.is_public = visibility == Profile.Visibility.PUBLIC
            if visibility == Profile.Visibility.PRIVATE:
                validated_data["friend_requests_restricted"] = False

        instance = super().update(instance, validated_data)

        if (
            visibility == Profile.Visibility.PRIVATE
            and previous_visibility == Profile.Visibility.PUBLIC
            and not instance.requires_minor_privacy
        ):
            Follow.objects.filter(following=instance.user).delete()

        if (
            not previous_friend_requests_restricted
            and instance.friend_requests_restricted
        ):
            Friendship.objects.filter(
                status=Friendship.STATUS_ACCEPTED,
            ).filter(
                Q(user1=instance.user) | Q(user2=instance.user)
            ).delete()
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
            ).filter(
                Q(author=instance.user) | Q(target_user=instance.user) | Q(recipient_states__user=instance.user)
            ).delete()

        return instance


class UserVisibilityBlockSerializer(serializers.ModelSerializer):
    id = serializers.IntegerField(source="blocked_user_id", read_only=True)
    username = serializers.CharField(source="blocked_user.username", read_only=True)

    class Meta:
        model = UserVisibilityBlock
        fields = ["id", "username", "created_at"]


class CreateUserVisibilityBlockSerializer(serializers.Serializer):
    user_id = serializers.IntegerField()

    def validate_user_id(self, value):
        request = self.context["request"]
        if value == request.user.id:
            raise serializers.ValidationError("You cannot block yourself.")
        if not User.objects.filter(id=value).exists():
            raise serializers.ValidationError("User not found.")
        return value

    def create(self, validated_data):
        request = self.context["request"]
        block, _ = UserVisibilityBlock.objects.get_or_create(
            owner=request.user,
            blocked_user_id=validated_data["user_id"],
        )
        return block

class UserMiniSerializer(serializers.ModelSerializer):
    bio = serializers.CharField(source="profile.bio", read_only=True)
    avatar = serializers.SerializerMethodField()
    display_name = serializers.SerializerMethodField()
    
    class Meta:
        model = User
        fields = ["id", "username", "display_name", "bio", "avatar"]
    
    def get_avatar(self, obj):
        # si tienes Profile con related_name="profile"
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None

    def get_display_name(self, obj):
        full_name = f"{(obj.first_name or '').strip()} {(obj.last_name or '').strip()}".strip()
        return full_name or obj.username


class UserMiniWithFollowersCountSerializer(UserMiniSerializer):
    followers_count = serializers.IntegerField(read_only=True)

    class Meta(UserMiniSerializer.Meta):
        fields = UserMiniSerializer.Meta.fields + ["followers_count"]


class UserSearchSerializer(serializers.ModelSerializer):
    class Meta:
        model = User
        fields = ["id", "username", "first_name", "last_name"]




class SocialActivityActorSerializer(serializers.Serializer):
    id = serializers.IntegerField()
    username = serializers.CharField()
    avatar = serializers.CharField(allow_null=True)


class SocialActivityMovieSerializer(serializers.Serializer):
    id = serializers.IntegerField()
    title_english = serializers.CharField()
    title_spanish = serializers.CharField(allow_null=True)
    release_year = serializers.IntegerField(allow_null=True)
    image = serializers.CharField(allow_null=True)
    type = serializers.CharField(allow_null=True)
    genre = serializers.CharField(allow_null=True)
    display_rating = serializers.FloatField(allow_null=True)
    my_rating = serializers.IntegerField(allow_null=True)
    following_avg_rating = serializers.FloatField(allow_null=True)
    following_ratings_count = serializers.IntegerField()


class SocialActivitySerializer(serializers.Serializer):
    id = serializers.CharField()
    activity_type = serializers.ChoiceField(choices=[
        "rating",
        "public_comment",
        "public_comment_reaction",
        "private_message",
        "private_comment_reaction",
        "video_reaction_received",
        "video_reaction_given",
        "video_reaction_created",
        "comment_reactions_received_summary",
        "video_reactions_received_summary",
    ])
    type = serializers.SerializerMethodField()
    created_at = serializers.DateTimeField()
    updated_at = serializers.DateTimeField(allow_null=True)
    activity_at = serializers.DateTimeField()
    timestamp = serializers.SerializerMethodField()
    actor = serializers.SerializerMethodField()
    movie = serializers.SerializerMethodField()
    payload = serializers.DictField()
    score = serializers.SerializerMethodField()
    target_user = serializers.SerializerMethodField()
    comment_text = serializers.SerializerMethodField()
    comment_id = serializers.SerializerMethodField()
    direction = serializers.SerializerMethodField()
    reaction_type = serializers.SerializerMethodField()
    reaction_value = serializers.SerializerMethodField()
    reaction_id = serializers.SerializerMethodField()
    video_comment_id = serializers.SerializerMethodField()
    video_url = serializers.SerializerMethodField()
    video_owner = serializers.SerializerMethodField()
    sender = serializers.SerializerMethodField()
    recipient = serializers.SerializerMethodField()
    counterpart = serializers.SerializerMethodField()
    is_received_reaction = serializers.SerializerMethodField()
    is_given_reaction = serializers.SerializerMethodField()
    owner = serializers.SerializerMethodField()
    likes_count = serializers.SerializerMethodField()
    dislikes_count = serializers.SerializerMethodField()
    users_who_liked = serializers.SerializerMethodField()
    users_who_disliked = serializers.SerializerMethodField()
    latest_reaction_at = serializers.SerializerMethodField()
    object_created_at = serializers.SerializerMethodField()

    def to_representation(self, instance):
        result = super().to_representation(instance)
        payload = instance.get("payload") or {}
        for field in ("conversation_key", "participants", "is_group"):
            if field in payload:
                result[field] = payload[field]
        return result

    def get_type(self, obj):
        mapping = {
            "rating": "rating",
            "public_comment": "public_comment",
            "public_comment_reaction": "public_comment_reaction",
            "private_message": "private_message",
            "private_comment_reaction": "private_comment_reaction",
            "video_reaction_received": "video_reaction_received",
            "video_reaction_given": "video_reaction_given",
            "video_reaction_created": "video_reaction_created",
            "comment_reactions_received_summary": "comment_reactions_received_summary",
            "video_reactions_received_summary": "video_reactions_received_summary",
        }
        return mapping.get(obj.get("activity_type"), obj.get("activity_type"))

    def _payload_value(self, obj, key):
        return (obj.get("payload") or {}).get(key)

    def get_owner(self, obj): return self._payload_value(obj, "owner")
    def get_likes_count(self, obj): return self._payload_value(obj, "likes_count")
    def get_dislikes_count(self, obj): return self._payload_value(obj, "dislikes_count")
    def get_users_who_liked(self, obj): return self._payload_value(obj, "users_who_liked")
    def get_users_who_disliked(self, obj): return self._payload_value(obj, "users_who_disliked")
    def get_latest_reaction_at(self, obj): return self._payload_value(obj, "latest_reaction_at")
    def get_object_created_at(self, obj): return self._payload_value(obj, "object_created_at")

    def get_score(self, obj):
        return (obj.get("payload") or {}).get("score")

    def get_target_user(self, obj):
        payload = obj.get("payload") or {}
        return payload.get("target_user") or payload.get("comment_author")

    def get_comment_text(self, obj):
        payload = obj.get("payload") or {}
        return payload.get("content") or payload.get("comment_text") or payload.get("comment_excerpt")

    def get_comment_id(self, obj):
        return (obj.get("payload") or {}).get("comment_id")

    def get_direction(self, obj):
        return (obj.get("payload") or {}).get("direction")

    def get_reaction_type(self, obj):
        return (obj.get("payload") or {}).get("reaction_type")

    def get_reaction_value(self, obj):
        payload = obj.get("payload") or {}
        return payload.get("reaction_value") or payload.get("reaction_type")

    def get_reaction_id(self, obj):
        return (obj.get("payload") or {}).get("reaction_id")

    def get_video_comment_id(self, obj):
        return (obj.get("payload") or {}).get("video_comment_id")

    def get_video_url(self, obj):
        url = self._payload_value(obj, "video_url")
        if url and url.startswith(PLAYBACK_PATH):
            return url
        return self._build_absolute_media_url(url)

    def get_timestamp(self, obj):
        return obj.get("timestamp") or obj.get("created_at")

    def get_video_owner(self, obj):
        return (obj.get("payload") or {}).get("video_owner")

    def get_sender(self, obj):
        return (obj.get("payload") or {}).get("sender")

    def get_recipient(self, obj):
        payload = obj.get("payload") or {}
        return payload.get("recipient") or payload.get("target_user")

    def get_counterpart(self, obj):
        payload = obj.get("payload") or {}
        return (
            payload.get("counterpart")
            or payload.get("target_user")
            or payload.get("comment_author")
        )

    def get_is_received_reaction(self, obj):
        return bool((obj.get("payload") or {}).get("is_received_reaction"))

    def get_is_given_reaction(self, obj):
        return bool((obj.get("payload") or {}).get("is_given_reaction"))

    def get_actor(self, obj):
        actor = obj.get("actor") or {}
        avatar = actor.get("avatar")
        return {
            "id": actor.get("id"),
            "username": actor.get("username"),
            "avatar": self._build_absolute_media_url(avatar),
        }

    def get_movie(self, obj):
        movie = obj.get("movie") or {}
        return {
            "id": movie.get("id"),
            "title_english": movie.get("title_english"),
            "title_spanish": movie.get("title_spanish"),
            "release_year": movie.get("release_year"),
            "image": self._build_absolute_media_url(movie.get("image")),
            "type": movie.get("type"),
            "genre": movie.get("genre"),
            "display_rating": movie.get("display_rating"),
            "my_rating": movie.get("my_rating"),
            "following_avg_rating": movie.get("following_avg_rating"),
            "following_ratings_count": movie.get("following_ratings_count", 0),
        }

    def _build_absolute_media_url(self, value):
        if not value:
            return None
        request = self.context.get("request")
        if request and isinstance(value, str) and value.startswith("/"):
            return request.build_absolute_uri(value)
        return value

class FriendMentionSerializer(serializers.ModelSerializer):
    avatar = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = ["id", "username", "avatar"]

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None


class SocialListUserSerializer(serializers.ModelSerializer):
    display_name = serializers.SerializerMethodField()
    avatar_url = serializers.SerializerMethodField()
    followers_count = serializers.IntegerField(read_only=True)

    class Meta:
        model = User
        fields = ["id", "username", "display_name", "avatar_url", "followers_count"]

    def get_display_name(self, obj):
        profile = getattr(obj, "profile", None)
        display_name = getattr(profile, "display_name", None)
        return display_name or obj.username

    def get_avatar_url(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None
    
class PostListSerializer(serializers.ModelSerializer):
    author = UserMiniSerializer(read_only=True)
    avg_rating = serializers.FloatField(read_only=True)
    ratings_count = serializers.IntegerField(read_only=True)
    comments_count = serializers.IntegerField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True)

    class Meta:
        model = Post
        fields = ["id", "author", "text", "image", "created_at", "avg_rating", "ratings_count", "comments_count", "my_rating"]

    
class PostCreateSerializer(serializers.ModelSerializer):
    class Meta:
        model = Post
        fields = ["text", "image"]


class PostDetailSerializer(serializers.ModelSerializer):
    author = UserMiniSerializer(read_only=True)
    avg_rating = serializers.FloatField(read_only=True)
    ratings_count = serializers.IntegerField(read_only=True)
    comments_count = serializers.IntegerField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True)

    class Meta:
        model = Post
        fields = ["id", "author", "text", "image", "created_at", "avg_rating", "ratings_count", "comments_count", "my_rating"]

    
class PostWriteSerializer(serializers.ModelSerializer):
    class Meta:
        model = Post
        fields = ["text", "image"]


class RegisterSerializer(serializers.ModelSerializer):
    username = serializers.CharField(
        min_length=8,
        validators=[
            UnicodeUsernameValidator(),
            UniqueValidator(
                queryset=User.objects.all(),
                message="A user with that username already exists.",
            ),
        ],
        help_text="At least 8 characters. Letters, digits and @/./+/-/_ only.",
    )
    email = serializers.EmailField(
        validators=[
            UniqueValidator(
                queryset=User.objects.all(),
                message="A user with that email already exists.",
            )
        ]
    )
    password = serializers.CharField(write_only=True, min_length=6)
    password_confirmation = serializers.CharField(write_only=True, min_length=6)
    first_name = serializers.CharField(required=True, allow_blank=False)
    last_name = serializers.CharField(required=True, allow_blank=False)
    birth_date = serializers.DateField(required=True)
    accept_terms = serializers.BooleanField(write_only=True, required=True)
    terms_version = serializers.CharField(write_only=True, required=True, allow_blank=False, max_length=50)

    class Meta:
        model = User
        fields = [
            "id",
            "username",
            "first_name",
            "last_name",
            "email",
            "password",
            "password_confirmation",
            "birth_date",
            "accept_terms",
            "terms_version",
        ]
        read_only_fields = ["id"]


    def validate(self, attrs):
        cleanup_expired_pending_registrations()

        if attrs.get("accept_terms") is not True:
            raise serializers.ValidationError({"accept_terms": "You must accept the Terms and Policies."})

        username = attrs.get("username")
        email = attrs.get("email")

        if User.objects.filter(username__iexact=username).exists():
            raise serializers.ValidationError(
                {"username": "A user with that username already exists."}
            )

        if User.objects.filter(email__iexact=email).exists():
            raise serializers.ValidationError(
                {"email": "A user with that email already exists."}
            )

        conflicting_pending = active_pending_registrations().filter(
            Q(username__iexact=username) | Q(email__iexact=email)
        )
        for pending in conflicting_pending:
            if pending.username.lower() != username.lower() or pending.email.lower() != email.lower():
                errors = {}
                if pending.username.lower() == username.lower():
                    errors["username"] = "A pending registration is already using that username."
                if pending.email.lower() == email.lower():
                    errors["email"] = "A pending registration is already using that email."
                raise serializers.ValidationError(errors)

        age = calculate_age_from_birth_date(attrs["birth_date"])
        if age < 0:
            raise serializers.ValidationError(
                {"birth_date": "Birth date cannot be in the future."}
            )

        if age < 13:
            raise serializers.ValidationError(
                {"birth_date": "Debes tener al menos 13 años para registrarte."}
            )

        if attrs.get("password") != attrs.get("password_confirmation"):
            raise serializers.ValidationError({"password": "Passwords do not match."})
        return attrs

    def create(self, validated_data):
        validated_data.pop("accept_terms")
        validated_data["terms_accepted_at"] = timezone.now()
        validated_data.pop("password_confirmation", None)
        password = validated_data.pop("password")
        username = validated_data["username"]
        email = validated_data["email"]

        PendingUserRegistration.objects.filter(
            username__iexact=username,
            email__iexact=email,
            confirmed_at__isnull=True,
        ).delete()

        return PendingUserRegistration.objects.create(
            **validated_data,
            password=make_password(password),
        )


class ContentReportCreateSerializer(serializers.ModelSerializer):
    type = serializers.ChoiceField(source="content_type", choices=ContentReport.ContentType.choices, write_only=True)
    reported_user = serializers.IntegerField(required=False, allow_null=True, write_only=True)

    class Meta:
        model = ContentReport
        fields = ["id", "type", "object_id", "reported_user", "reason", "details", "status", "created_at"]
        read_only_fields = ["id", "status", "created_at"]
        extra_kwargs = {
            "object_id": {"required": False, "allow_null": True, "write_only": True},
            "details": {"required": False, "allow_blank": True, "write_only": True},
            "reason": {"write_only": True},
        }

    def validate(self, attrs):
        reporter = self.context["request"].user
        content_type = attrs["content_type"]
        object_id = attrs.get("object_id")
        reported_user_id = attrs.get("reported_user")

        if content_type == ContentReport.ContentType.USER:
            if object_id is not None or reported_user_id is None:
                raise serializers.ValidationError("User reports require reported_user and no object_id.")
            try:
                target_user = User.objects.get(pk=reported_user_id)
            except User.DoesNotExist:
                raise NotFound("The reported user does not exist.")
            attrs["reported_user"] = target_user
            duplicate_filter = {"reported_user": target_user, "object_id__isnull": True}
        else:
            if object_id is None or reported_user_id is not None:
                raise serializers.ValidationError("Content reports require object_id and no reported_user.")
            model = Comment if content_type == ContentReport.ContentType.COMMENT else VideoComment
            try:
                target = model.objects.get(pk=object_id)
            except model.DoesNotExist:
                raise NotFound("The reported object does not exist.")
            target_user = target.author if content_type == ContentReport.ContentType.COMMENT else target.user
            duplicate_filter = {"object_id": object_id, "reported_user__isnull": True}

        if target_user.pk == reporter.pk:
            raise PermissionDenied("You cannot report yourself or your own content.")

        if ContentReport.objects.filter(
            reporter=reporter,
            content_type=content_type,
            status__in=[ContentReport.Status.PENDING, ContentReport.Status.UNDER_REVIEW],
            **duplicate_filter,
        ).exists():
            raise serializers.ValidationError("An active report for this target already exists.")
        return attrs

    def create(self, validated_data):
        return ContentReport.objects.create(reporter=self.context["request"].user, **validated_data)


class VideoCommentUserSerializer(serializers.ModelSerializer):
    avatar = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = ["id", "username", "avatar"]

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None


class VideoCommentMovieSerializer(serializers.ModelSerializer):
    class Meta:
        model = Movie
        fields = ["id", "title_spanish", "title_english", "type", "image"]
        read_only_fields = fields


class VideoCommentSerializer(serializers.ModelSerializer):
    user = VideoCommentUserSerializer(read_only=True)
    video_url = serializers.SerializerMethodField()
    can_delete = serializers.SerializerMethodField()
    likes_count = serializers.IntegerField(read_only=True, default=0)
    dislikes_count = serializers.IntegerField(read_only=True, default=0)
    my_reaction = serializers.CharField(read_only=True, allow_null=True, default=None)

    class Meta:
        model = VideoComment
        fields = [
            "id", "user", "video_url", "duration_seconds", "mime_type",
            "file_size", "created_at", "updated_at", "can_delete",
            "likes_count", "dislikes_count", "my_reaction",
        ]
        read_only_fields = fields

    def get_video_url(self, obj):
        return video_playback_url(obj, self.context.get("request"))

    def get_can_delete(self, obj):
        request = self.context.get("request")
        user = getattr(request, "user", None)
        return bool(user and user.is_authenticated and obj.user_id == user.id)


class FollowingVideoReactionSerializer(VideoCommentSerializer):
    """Video comment representation enriched for the following feed."""

    movie = VideoCommentMovieSerializer(read_only=True)

    class Meta(VideoCommentSerializer.Meta):
        fields = [*VideoCommentSerializer.Meta.fields, "movie"]
        read_only_fields = fields


class VideoCommentUploadSerializer(serializers.Serializer):
    video = serializers.FileField(write_only=True)


class VideoCommentReactionSerializer(serializers.Serializer):
    reaction = serializers.ChoiceField(choices=VideoCommentReaction.REACTION_CHOICES)

    def to_internal_value(self, data):
        payload = data.copy()
        if "reaction" not in payload and "reaction_type" in payload:
            payload["reaction"] = payload["reaction_type"]
        return super().to_internal_value(payload)


class DirectedMembershipSerializerMixin:
    def to_representation(self, instance):
        if instance.individual_dispatch and not getattr(instance, "_individual_conversation", False):
            viewer = getattr(self.context.get("request"), "user", None)
            contexts = [self.to_representation(comment) for comment in instance.conversation_contexts(viewer)]
            if not contexts:
                return {}
            payload = dict(contexts[0])
            if len(contexts) > 1:
                payload["conversation_contexts"] = contexts
            return payload
        payload = super().to_representation(instance)
        if instance.visibility != Comment.VISIBILITY_MENTIONED:
            return payload
        request = self.context.get("request")
        viewer = getattr(request, "user", None)
        participants = instance.directed_participants()
        serialize = lambda users: DirectedConversationOtherUserSerializer(users, many=True, context=self.context).data
        payload.update({
            "participants": serialize(participants),
            "recipients": serialize(instance.directed_recipients()),
            "other_participants": serialize([user for user in participants if user.pk != getattr(viewer, "pk", None)]),
            "conversation_key": instance.conversation_key,
            "is_group": len(participants) > 2,
            "is_read": instance.is_read_by(viewer) if viewer and viewer.is_authenticated else instance.is_read,
        })
        return payload


class CommentSerializer(DirectedMembershipSerializerMixin, serializers.ModelSerializer):
    author = UserMiniSerializer(read_only=True)
    target_user = serializers.PrimaryKeyRelatedField(read_only=True)
    mentioned_usernames = serializers.ListField(child=serializers.CharField(), write_only=True, required=False, allow_empty=False)
    reply_to_comment_id = serializers.IntegerField(write_only=True, required=False, min_value=1)
    conversation_key = serializers.CharField(write_only=True, required=False)
    mentioned_username = serializers.CharField(write_only=True, required=False, allow_blank=True)
    recipient_username = serializers.CharField(write_only=True, required=False, allow_blank=True)
    likes_count = serializers.IntegerField(read_only=True)
    dislikes_count = serializers.IntegerField(read_only=True)
    my_reaction = serializers.CharField(read_only=True, allow_null=True)
    author_username = serializers.CharField(source="author.username", read_only=True)
    author_display_name = serializers.SerializerMethodField()
    author_avatar = serializers.SerializerMethodField()

    class Meta:
        model = Comment
        fields = [
            "id", "author", "movie", "target_user", "body", "visibility",
            "mentioned_username", "recipient_username", "mentioned_usernames", "reply_to_comment_id", "conversation_key",
            "created_at", "updated_at", "likes_count", "dislikes_count", "my_reaction",
            "author_username", "author_display_name", "author_avatar",
        ]
        read_only_fields = [
            "id", "author", "movie", "target_user", "visibility",
            "created_at", "updated_at", "likes_count", "dislikes_count", "my_reaction",
        ]

    def create(self, validated_data):
        validated_data.pop("mentioned_username", None)
        validated_data.pop("recipient_username", None)
        validated_data.pop("mentioned_usernames", None)
        validated_data.pop("reply_to_comment_id", None)
        validated_data.pop("conversation_key", None)
        return super().create(validated_data)

    def update(self, instance, validated_data):
        for field in ("mentioned_username", "recipient_username", "mentioned_usernames", "reply_to_comment_id", "conversation_key"):
            validated_data.pop(field, None)
        return super().update(instance, validated_data)

    def get_author_avatar(self, obj):
        if hasattr(obj.author, "profile") and obj.author.profile.avatar:
            request = self.context.get("request")
            url = obj.author.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None

    def get_author_display_name(self, obj):
        full_name = f"{(obj.author.first_name or '').strip()} {(obj.author.last_name or '').strip()}".strip()
        return full_name or obj.author.username


class DirectedConversationOtherUserSerializer(serializers.ModelSerializer):
    display_name = serializers.SerializerMethodField()
    avatar = serializers.SerializerMethodField()
    restricted_current_user = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = ["id", "username", "display_name", "avatar", "restricted_current_user"]

    def get_display_name(self, obj):
        full_name = f"{(obj.first_name or '').strip()} {(obj.last_name or '').strip()}".strip()
        return full_name or obj.username

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None

    def get_restricted_current_user(self, obj):
        if hasattr(obj, "restricted_current_user"):
            return bool(obj.restricted_current_user)
        request = self.context.get("request")
        user = getattr(request, "user", None)
        if not user or not user.is_authenticated or obj == user:
            return False
        return are_users_restricted(obj, user)


class DirectedMessageMovieSerializer(serializers.ModelSerializer):
    class Meta:
        model = Movie
        fields = [
            "id",
            "title_english",
            "title_spanish",
            "type",
            "genre",
            "release_year",
            "image",
        ]


class DirectedConversationMessageSerializer(DirectedMembershipSerializerMixin, serializers.ModelSerializer):
    author = DirectedConversationOtherUserSerializer(read_only=True)
    movie = DirectedMessageMovieSerializer(read_only=True)
    target_user = DirectedConversationOtherUserSerializer(read_only=True)
    likes_count = serializers.SerializerMethodField()
    dislikes_count = serializers.SerializerMethodField()
    my_reaction = serializers.SerializerMethodField()
    sender = serializers.SerializerMethodField()
    recipient = serializers.SerializerMethodField()
    counterpart = serializers.SerializerMethodField()
    direction = serializers.SerializerMethodField()
    body = serializers.CharField(read_only=True)
    content = serializers.CharField(source="body", read_only=True)
    text = serializers.CharField(source="body", read_only=True)
    author_username = serializers.CharField(source="author.username", read_only=True)
    author_display_name = serializers.SerializerMethodField()
    author_avatar = serializers.SerializerMethodField()

    class Meta:
        model = Comment
        fields = [
            "id",
            "body",
            "content",
            "text",
            "created_at",
            "updated_at",
            "likes_count",
            "dislikes_count",
            "my_reaction",
            "author",
            "sender",
            "author_username",
            "author_display_name",
            "author_avatar",
            "target_user",
            "recipient",
            "counterpart",
            "direction",
            "movie",
        ]

    def get_sender(self, obj):
        return DirectedConversationOtherUserSerializer(obj.author, context=self.context).data

    def get_likes_count(self, obj):
        if hasattr(obj, "likes_count"):
            return obj.likes_count or 0
        return obj.reactions.filter(
            reaction_type=CommentReaction.REACT_LIKE
        ).count()

    def get_dislikes_count(self, obj):
        if hasattr(obj, "dislikes_count"):
            return obj.dislikes_count or 0
        return obj.reactions.filter(
            reaction_type=CommentReaction.REACT_DISLIKE
        ).count()

    def get_my_reaction(self, obj):
        if hasattr(obj, "my_reaction"):
            return obj.my_reaction

        request = self.context.get("request")
        user = getattr(request, "user", None)
        if not user or not user.is_authenticated:
            return None

        return (
            CommentReaction.objects.filter(comment_id=obj.id, user_id=user.id)
            .values_list("reaction_type", flat=True)
            .first()
        )

    def get_recipient(self, obj):
        if not obj.target_user_id:
            return None
        return DirectedConversationOtherUserSerializer(obj.target_user, context=self.context).data

    def get_counterpart(self, obj):
        request = self.context.get("request")
        user = getattr(request, "user", None)
        target = obj.target_user if user and obj.author_id == user.id else obj.author
        return DirectedConversationOtherUserSerializer(target, context=self.context).data

    def get_direction(self, obj):
        request = self.context.get("request")
        user = getattr(request, "user", None)
        return "sent" if user and obj.author_id == user.id else "received"

    def get_author_display_name(self, obj):
        full_name = f"{(obj.author.first_name or '').strip()} {(obj.author.last_name or '').strip()}".strip()
        return full_name or obj.author.username

    def get_author_avatar(self, obj):
        if hasattr(obj.author, "profile") and obj.author.profile.avatar:
            request = self.context.get("request")
            url = obj.author.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None


class DirectedConversationSerializer(serializers.Serializer):
    conversation_key = serializers.CharField(read_only=True)
    is_group = serializers.BooleanField(read_only=True)
    participants = DirectedConversationOtherUserSerializer(read_only=True, many=True)
    other_participants = DirectedConversationOtherUserSerializer(read_only=True, many=True)
    other_user = DirectedConversationOtherUserSerializer(read_only=True)
    counterpart = DirectedConversationOtherUserSerializer(read_only=True)
    recipient = DirectedConversationOtherUserSerializer(read_only=True, allow_null=True)
    direction = serializers.CharField(read_only=True)
    last_message_at = serializers.DateTimeField(read_only=True)
    messages_preview = DirectedConversationMessageSerializer(read_only=True, many=True)
    messages_endpoint = serializers.CharField(read_only=True)


class MeMessageAuthorSerializer(serializers.ModelSerializer):
    avatar = serializers.SerializerMethodField()
    restricted_current_user = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = ["id", "username", "avatar", "restricted_current_user"]

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None

    def get_restricted_current_user(self, obj):
        if hasattr(obj, "restricted_current_user"):
            return bool(obj.restricted_current_user)
        request = self.context.get("request")
        user = getattr(request, "user", None)
        if not user or not user.is_authenticated or obj == user:
            return False
        return are_users_restricted(obj, user)


class MeMessageMovieSerializer(DirectedMessageMovieSerializer):
    pass


class MeMessageSerializer(DirectedMembershipSerializerMixin, serializers.ModelSerializer):
    author = MeMessageAuthorSerializer(read_only=True)
    target_user = MeMessageAuthorSerializer(read_only=True)
    movie = MeMessageMovieSerializer(read_only=True)
    direction = serializers.SerializerMethodField()
    sender = serializers.SerializerMethodField()
    recipient = serializers.SerializerMethodField()
    counterpart = serializers.SerializerMethodField()
    type = serializers.SerializerMethodField()

    class Meta:
        model = Comment
        fields = [
            "id",
            "type",
            "body",
            "created_at",
            "author",
            "target_user",
            "sender",
            "recipient",
            "counterpart",
            "movie",
            "is_read",
            "direction",
        ]

    def get_direction(self, obj):
        request = self.context.get("request")
        user = getattr(request, "user", None)
        return "sent" if user and obj.author_id == user.id else "received"

    def get_type(self, obj):
        return "private_message"

    def get_sender(self, obj):
        return MeMessageAuthorSerializer(obj.author, context=self.context).data

    def get_recipient(self, obj):
        if not obj.target_user_id:
            return None
        return MeMessageAuthorSerializer(obj.target_user, context=self.context).data

    def get_counterpart(self, obj):
        request = self.context.get("request")
        user = getattr(request, "user", None)
        target = obj.target_user if user and obj.author_id == user.id else obj.author
        return MeMessageAuthorSerializer(target, context=self.context).data


class PublicCommentFeedSerializer(CommentSerializer):
    author_followers_count = serializers.IntegerField(read_only=True)
    is_following_author = serializers.BooleanField(read_only=True)
    is_friend_author = serializers.BooleanField(read_only=True)

    class Meta(CommentSerializer.Meta):
        fields = [
            *CommentSerializer.Meta.fields,
            "author_followers_count",
            "is_following_author",
            "is_friend_author",
        ]
        read_only_fields = [
            *CommentSerializer.Meta.read_only_fields,
            "author_followers_count",
            "is_following_author",
            "is_friend_author",
        ]


class CommentReactionSerializer(serializers.Serializer):
    reaction = serializers.ChoiceField(
        choices=[CommentReaction.REACT_LIKE, CommentReaction.REACT_DISLIKE],
    )

    def to_internal_value(self, data):
        payload = dict(data)
        if "reaction" not in payload and "reaction_type" in payload:
            payload["reaction"] = payload["reaction_type"]
        return super().to_internal_value(payload)


class MovieAutocompleteSerializer(serializers.ModelSerializer):
    class Meta:
        model = Movie
        fields = [
            "id",
            "image",
            "title_spanish",
            "title_english",
            "type",
            "release_year",
            "genre",
            "director",
            "cast_members",
        ]


class MovieListSerializer(serializers.ModelSerializer):
    author = UserMiniSerializer(read_only=True)
    tmdb_url = serializers.SerializerMethodField()
    real_ratings_count = serializers.IntegerField(read_only=True)
    real_ratings_avg = serializers.FloatField(read_only=True)
    display_rating = serializers.FloatField(read_only=True)
    general_rating = serializers.FloatField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True)
    following_avg_rating = serializers.FloatField(read_only=True, allow_null=True)
    following_ratings_count = serializers.IntegerField(read_only=True)
    comments_count = serializers.IntegerField(read_only=True)
    is_in_my_list = serializers.BooleanField(read_only=True)
    is_in_my_recommendations = serializers.BooleanField(read_only=True)

    class Meta:
        model = Movie
        fields = [
            "id", "author",
            "title_english", "title_spanish",
            "type", "tmdb_id", "tmdb_url", "genre", "release_year",
            "director", "cast_members", "synopsis", "synopsis_es",
            "image", "external_rating", "external_votes",
            "real_ratings_count", "real_ratings_avg",
            "display_rating", "general_rating", "my_rating", "following_avg_rating", "following_ratings_count", "comments_count",
            "is_in_my_list",
            "is_in_my_recommendations",
        ]

    def get_tmdb_url(self, obj):
        if not obj.tmdb_id:
            return None
        tmdb_kind = "tv" if obj.type == Movie.SERIES else "movie"
        return f"https://www.themoviedb.org/{tmdb_kind}/{obj.tmdb_id}"


class MovieSearchLightSerializer(serializers.ModelSerializer):
    search_rank = serializers.FloatField(read_only=True)
    display_rating = serializers.FloatField(read_only=True)

    class Meta:
        model = Movie
        fields = [
            "id",
            "image",
            "title_spanish",
            "title_english",
            "type",
            "genre",
            "release_year",
            "director",
            "cast_members",
            "external_rating",
            "external_votes",
            "display_rating",
            "search_rank",
        ]


class MovieSearchResultSerializer(serializers.ModelSerializer):
    author = UserMiniSerializer(read_only=True)
    search_rank = serializers.FloatField(read_only=True)
    real_ratings_count = serializers.IntegerField(read_only=True)
    real_ratings_avg = serializers.FloatField(read_only=True)
    display_rating = serializers.FloatField(read_only=True)
    general_rating = serializers.FloatField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True)
    following_avg_rating = serializers.FloatField(read_only=True, allow_null=True)
    following_ratings_count = serializers.IntegerField(read_only=True)
    comments_count = serializers.IntegerField(read_only=True)
    is_in_my_list = serializers.BooleanField(read_only=True)
    is_in_my_recommendations = serializers.BooleanField(read_only=True)

    class Meta:
        model = Movie
        fields = [
            "id", "author",
            "title_english", "title_spanish",
            "type", "genre", "release_year",
            "director", "cast_members", "synopsis", "synopsis_es",
            "image", "external_rating", "external_votes", "created_at", "updated_at",
            "real_ratings_count", "real_ratings_avg",
            "display_rating", "general_rating", "my_rating", "following_avg_rating", "following_ratings_count", "comments_count",
            "is_in_my_list", "is_in_my_recommendations",
            "search_rank",
        ]


class MyMovieListItemSerializer(serializers.ModelSerializer):
    id = serializers.IntegerField(source="movie.id", read_only=True)
    title_english = serializers.CharField(source="movie.title_english", read_only=True)
    title_spanish = serializers.CharField(source="movie.title_spanish", read_only=True)
    image = serializers.CharField(source="movie.image", read_only=True)
    type = serializers.CharField(source="movie.type", read_only=True)

    class Meta:
        model = MovieListItem
        fields = ["id", "title_english", "title_spanish", "image", "type"]


class MyMovieRecommendationItemSerializer(serializers.ModelSerializer):
    id = serializers.IntegerField(source="movie.id", read_only=True)
    title_english = serializers.CharField(source="movie.title_english", read_only=True)
    title_spanish = serializers.CharField(source="movie.title_spanish", read_only=True)
    image = serializers.CharField(source="movie.image", read_only=True)

    class Meta:
        model = MovieRecommendationItem
        fields = ["id", "title_english", "title_spanish", "image"]


class UserMovieRecommendationItemSerializer(serializers.ModelSerializer):
    id = serializers.IntegerField(source="movie.id", read_only=True)
    title_english = serializers.CharField(source="movie.title_english", read_only=True)
    title_spanish = serializers.CharField(source="movie.title_spanish", read_only=True)
    image = serializers.CharField(source="movie.image", read_only=True)
    genre = serializers.CharField(source="movie.genre", read_only=True)
    type = serializers.CharField(source="movie.type", read_only=True)
    release_year = serializers.IntegerField(source="movie.release_year", read_only=True)
    director = serializers.CharField(source="movie.director", read_only=True)
    cast_members = serializers.CharField(source="movie.cast_members", read_only=True)

    class Meta:
        model = MovieRecommendationItem
        fields = [
            "id",
            "title_english",
            "title_spanish",
            "image",
            "genre",
            "type",
            "release_year",
            "director",
            "cast_members",
        ]


class MovieRatingSerializer(serializers.Serializer):
    score = serializers.IntegerField(min_value=1, max_value=10)


class ProfileFavoriteMovieSerializer(serializers.ModelSerializer):
    display_rating = serializers.FloatField(read_only=True)
    general_rating = serializers.FloatField(read_only=True)
    following_avg_rating = serializers.FloatField(read_only=True, allow_null=True)
    following_ratings_count = serializers.IntegerField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True, allow_null=True)
    owner_rating = serializers.IntegerField(read_only=True, allow_null=True)
    owner_following_avg_rating = serializers.FloatField(read_only=True, allow_null=True)
    owner_following_ratings_count = serializers.IntegerField(read_only=True)

    class Meta:
        model = Movie
        fields = [
            "id",
            "title_english",
            "title_spanish",
            "image",
            "release_year",
            "genre",
            "type",
            "display_rating",
            "general_rating",
            "following_avg_rating",
            "following_ratings_count",
            "my_rating",
            "owner_rating",
            "owner_following_avg_rating",
            "owner_following_ratings_count",
        ]


class ProfileFavoriteSlotSerializer(serializers.Serializer):
    slot = serializers.IntegerField(min_value=1, max_value=3)
    movie = ProfileFavoriteMovieSerializer(allow_null=True)


class ProfileFavoriteSlotWriteSerializer(serializers.Serializer):
    movie_id = serializers.PrimaryKeyRelatedField(
        source="movie",
        queryset=Movie.objects.all(),
    )


class WeeklyRecommendationMovieSerializer(serializers.ModelSerializer):
    class Meta:
        model = Movie
        fields = [
            "id",
            "title_english",
            "title_spanish",
            "type",
            "genre",
            "release_year",
            "director",
            "synopsis",
            "synopsis_es",
            "image",
        ]


class WeeklyRecommendationItemSerializer(serializers.ModelSerializer):
    movie = WeeklyRecommendationMovieSerializer(read_only=True)
    weekly_score = serializers.FloatField(read_only=True)
    general_rating = serializers.FloatField(read_only=True)
    display_rating = serializers.FloatField(read_only=True)
    my_rating = serializers.IntegerField(read_only=True, allow_null=True)
    following_avg_rating = serializers.FloatField(read_only=True, allow_null=True)
    following_ratings_count = serializers.IntegerField(read_only=True)
    top_user = serializers.SerializerMethodField()

    def _serialize_top_user_avatar(self, avatar_value):
        if not avatar_value:
            return None

        if hasattr(avatar_value, "url"):
            return avatar_value.url

        avatar_path = str(avatar_value).strip()
        if not avatar_path:
            return None
        if avatar_path.startswith(("http://", "https://", "/")):
            return avatar_path

        media_url = settings.MEDIA_URL or "/media/"
        if not media_url.endswith("/"):
            media_url = f"{media_url}/"
        return f"{media_url}{avatar_path.lstrip('/')}"

    def get_top_user(self, obj):
        if getattr(obj, "top_user_id", None) is None:
            return None
        return {
            "id": obj.top_user_id,
            "username": obj.top_user_username,
            "avatar": self._serialize_top_user_avatar(getattr(obj, "top_user_avatar", None)),
            "followers_count": obj.top_user_followers_count or 0,
        }

    class Meta:
        model = WeeklyRecommendationItem
        fields = [
            "position",
            "movie",
            "weekly_score",
            "general_rating",
            "display_rating",
            "my_rating",
            "following_avg_rating",
            "following_ratings_count",
            "top_user",
        ]


class TastePreferenceBaseSerializer(serializers.ModelSerializer):
    class Meta:
        fields = [
            "score",
            "ratings_count",
            "count_1",
            "count_2",
            "count_3",
            "count_4",
            "count_5",
            "count_6",
            "count_7",
            "count_8",
            "count_9",
            "count_10",
        ]


class UserGenrePreferenceSerializer(TastePreferenceBaseSerializer):
    name = serializers.CharField(source="genre", read_only=True)

    class Meta(TastePreferenceBaseSerializer.Meta):
        model = UserGenrePreference
        fields = ["name", *TastePreferenceBaseSerializer.Meta.fields]


class UserTypePreferenceSerializer(TastePreferenceBaseSerializer):
    name = serializers.CharField(source="content_type", read_only=True)

    class Meta(TastePreferenceBaseSerializer.Meta):
        model = UserTypePreference
        fields = ["name", *TastePreferenceBaseSerializer.Meta.fields]


class UserDirectorPreferenceSerializer(TastePreferenceBaseSerializer):
    name = serializers.CharField(source="director", read_only=True)

    class Meta(TastePreferenceBaseSerializer.Meta):
        model = UserDirectorPreference
        fields = ["name", *TastePreferenceBaseSerializer.Meta.fields]


class UserTasteProfileInspectSerializer(serializers.ModelSerializer):
    genre_preferences = serializers.SerializerMethodField()
    type_preferences = serializers.SerializerMethodField()
    director_preferences = serializers.SerializerMethodField()

    def get_genre_preferences(self, obj):
        preferences = obj.user.genre_preferences.order_by("-score", "-ratings_count", "genre")
        return UserGenrePreferenceSerializer(preferences, many=True).data

    def get_type_preferences(self, obj):
        preferences = obj.user.type_preferences.order_by("-score", "-ratings_count", "content_type")
        return UserTypePreferenceSerializer(preferences, many=True).data

    def get_director_preferences(self, obj):
        preferences = obj.user.director_preferences.order_by("-score", "-ratings_count", "director")
        return UserDirectorPreferenceSerializer(preferences, many=True).data

    class Meta:
        model = UserTasteProfile
        fields = [
            "ratings_count",
            "last_updated_at",
            "genre_preferences",
            "type_preferences",
            "director_preferences",
        ]


class FriendRequestUserSummarySerializer(serializers.ModelSerializer):
    id = serializers.IntegerField(source="friendship_id", read_only=True)
    display_name = serializers.SerializerMethodField()
    avatar = serializers.SerializerMethodField()
    followers_count = serializers.IntegerField(read_only=True)

    class Meta:
        model = User
        fields = ["id", "username", "display_name", "avatar", "followers_count"]

    def get_display_name(self, obj):
        full_name = f"{(obj.first_name or '').strip()} {(obj.last_name or '').strip()}".strip()
        return full_name or obj.username

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None


class FriendshipUserSerializer(serializers.ModelSerializer):
    bio = serializers.CharField(source="profile.bio", read_only=True)
    avatar = serializers.SerializerMethodField()
    is_public = serializers.BooleanField(source="profile.is_public", read_only=True)

    class Meta:
        model = User
        fields = ["id", "username", "bio", "avatar", "is_public"]

    def get_avatar(self, obj):
        if hasattr(obj, "profile") and obj.profile.avatar:
            request = self.context.get("request")
            url = obj.profile.avatar.url
            return request.build_absolute_uri(url) if request else url
        return None


class FriendshipSerializer(serializers.ModelSerializer):
    requester = serializers.CharField(source="requester.username", read_only=True)
    recipient = serializers.SerializerMethodField()
    user = serializers.SerializerMethodField()

    class Meta:
        model = Friendship
        fields = ["id", "status", "requester", "recipient", "user", "created_at", "updated_at"]

    def get_recipient(self, obj):
        return obj.recipient.username

    def get_user(self, obj):
        request = self.context.get("request")
        if not request or not request.user.is_authenticated:
            return None
        return FriendshipUserSerializer(obj.other_user(request.user), context=self.context).data


class TMDbGenderSerializer(serializers.Serializer):
    code = serializers.IntegerField()
    label = serializers.CharField(allow_blank=True)


class TMDbPersonBriefSerializer(serializers.Serializer):
    tmdb_person_id = serializers.IntegerField(allow_null=True)
    name = serializers.CharField(allow_blank=True)
    profile_url = serializers.URLField(allow_null=True)
    known_for_department = serializers.CharField(allow_blank=True)
    gender = TMDbGenderSerializer()
    birthday = serializers.CharField(allow_null=True, allow_blank=True)
    deathday = serializers.CharField(allow_null=True, allow_blank=True)
    place_of_birth = serializers.CharField(allow_blank=True)
    facebook_url = serializers.URLField(allow_null=True)
    instagram_url = serializers.URLField(allow_null=True)
    x_url = serializers.URLField(allow_null=True)
    tmdb_url = serializers.URLField(allow_null=True)


class TMDbDirectorCreditSerializer(TMDbPersonBriefSerializer):
    job = serializers.CharField(allow_blank=True)


class TMDbCastCreditSerializer(TMDbPersonBriefSerializer):
    character = serializers.CharField(allow_blank=True)
    order = serializers.IntegerField(allow_null=True)
    seasons = serializers.ListField(child=serializers.IntegerField(), required=False)
    first_season = serializers.IntegerField(required=False)


class MovieCreditsSerializer(serializers.Serializer):
    movie_id = serializers.IntegerField()
    tmdb_id = serializers.IntegerField(allow_null=True)
    type = serializers.ChoiceField(choices=["movie", "tv"])
    director = TMDbDirectorCreditSerializer(many=True)
    cast = TMDbCastCreditSerializer(many=True)


class WatchProviderSerializer(serializers.Serializer):
    provider_id = serializers.IntegerField(allow_null=True)
    provider_name = serializers.CharField(allow_blank=True)
    logo_url = serializers.URLField(allow_blank=True)
    display_priority = serializers.IntegerField(allow_null=True)
    tmdb_watch_url = serializers.URLField(allow_blank=True)
    direct_url = serializers.URLField(allow_blank=True, allow_null=True)
    affiliate_url = serializers.URLField(allow_blank=True, allow_null=True)
    landing_url = serializers.URLField(allow_blank=True, allow_null=True)
    monetized_url = serializers.URLField(allow_blank=True, allow_null=True)
    is_clickable = serializers.BooleanField()
    monetization_type = serializers.ChoiceField(
        choices=["none", "affiliate", "cpa", "cpl", "custom"]
    )


class MovieWatchProvidersSerializer(serializers.Serializer):
    movie_id = serializers.IntegerField()
    tmdb_id = serializers.IntegerField(allow_null=True)
    type = serializers.CharField(allow_blank=True, allow_null=True)
    country = serializers.CharField()
    link = serializers.URLField(allow_blank=True)
    tmdb_url = serializers.URLField(allow_blank=True, allow_null=True)
    flatrate = WatchProviderSerializer(many=True)
    rent = WatchProviderSerializer(many=True)
    buy = WatchProviderSerializer(many=True)

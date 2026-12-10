from django.contrib import admin
from django.contrib.auth import get_user_model
from django.contrib.admin.options import IncorrectLookupParameters
from django import forms
from django.conf import settings
from django.utils.html import format_html
from django.db.models import Avg, Count, Q
from django.utils import timezone
from .video_storage import PRIVATE_VIDEO_PREFIX
from .models import (
    AppBranding,
    ContactMessage,
    ContactRecipient,
    Post,
    Rating,
    Follow,
    Friendship,
    Comment,
    Movie,
    MovieRating,
    PendingUserRegistration,
    PendingEmailChange,
    Profile,
    calculate_age_from_birth_date,
    UserVisibilityBlock,
    UserTasteProfile,
    UserGenrePreference,
    UserTypePreference,
    UserDirectorPreference,
    StreamingProviderLink,
    VideoComment,
    ContentReport,
)


@admin.register(ContactRecipient)
class ContactRecipientAdmin(admin.ModelAdmin):
    list_display = ("category", "email", "is_active", "updated_at")
    list_filter = ("category", "is_active")
    search_fields = ("email",)
    readonly_fields = ("created_at", "updated_at")


@admin.register(ContactMessage)
class ContactMessageAdmin(admin.ModelAdmin):
    list_display = (
        "user", "category", "subject", "recipient_email", "email_sent", "created_at"
    )
    list_filter = ("category", "email_sent", "created_at")
    search_fields = ("user__username", "user__email", "subject", "recipient_email")
    readonly_fields = (
        "user", "category", "subject", "message", "recipient_email", "email_sent",
        "email_error", "created_at",
    )
    list_select_related = ("user",)

    def has_add_permission(self, request):
        return False


@admin.register(Post)
class PostAdmin(admin.ModelAdmin):
    list_display = ("id", "author", "short_text", "avg_rating", "ratings_count", "created_at")
    list_filter = ("created_at", "author")
    search_fields = ("text", "author__username")

    def short_text(self, obj):
        return obj.text[:40]
    short_text.short_description = "Texto"

    def avg_rating(self, obj):
        return round(obj.avg_rating or 0, 2)
    avg_rating.short_description = "Promedio"

    def ratings_count(self, obj):
        return obj.ratings_count
    ratings_count.short_description = "# Ratings"

    def get_queryset(self, request):
        qs = super().get_queryset(request)
        return qs.annotate(
            avg_rating=Avg("ratings__score"),
            ratings_count=Count("ratings")
        )


@admin.register(Rating)
class RatingAdmin(admin.ModelAdmin):
    list_display = ("id", "user", "post", "score", "created_at")
    list_filter = ("score", "created_at")
    search_fields = ("user__username", "post__text")


@admin.register(Follow)
class FollowAdmin(admin.ModelAdmin):
    list_display = ("id", "follower", "following", "created_at")
    search_fields = ("follower__username", "following__username")


@admin.register(Friendship)
class FriendshipAdmin(admin.ModelAdmin):
    list_display = ("id", "requester", "user1", "user2", "status", "created_at", "updated_at")
    list_filter = ("status", "created_at", "updated_at")
    search_fields = ("requester__username", "user1__username", "user2__username")
    list_select_related = ("requester", "user1__profile", "user2__profile")

@admin.register(Comment)
class CommentAdmin(admin.ModelAdmin):
    list_display = ("id", "movie", "author", "visibility", "target_user", "is_hidden", "created_at", "updated_at")
    search_fields = ("body", "author__username", "target_user__username", "movie__title_english", "movie__title_spanish")
    list_filter = ("visibility", "is_hidden", "created_at")
    autocomplete_fields = ("movie", "author", "target_user")
    list_select_related = ("movie", "author", "target_user")


class MovieExactInputFilter(admin.SimpleListFilter):
    """Accept an exact value without enumerating the catalog or all users."""

    template = "admin/core/movie/input_filter.html"

    def lookups(self, request, model_admin):
        return ()

    def has_output(self):
        return True

    def choices(self, changelist):
        yield {
            "hidden_parameters": [
                (key, value)
                for key, values in changelist.filter_params.items()
                if key not in {self.parameter_name, "p"}
                for value in values
            ],
            "clear_url": changelist.get_query_string(remove=[self.parameter_name, "p"]),
        }

    def queryset(self, request, queryset):
        if self.value() not in (None, ""):
            try:
                return queryset.filter(**{self.parameter_name: self.value()})
            except (ValueError, TypeError) as exc:
                raise IncorrectLookupParameters(exc)
        return queryset


class MovieGenreFilter(MovieExactInputFilter):
    title = "género (valor exacto)"
    parameter_name = "genre__exact"


class MovieYearFilter(MovieExactInputFilter):
    title = "año de estreno"
    parameter_name = "release_year__exact"


class MovieAuthorFilter(MovieExactInputFilter):
    title = "autor (ID)"
    parameter_name = "author__id__exact"


@admin.register(Movie)
class MovieAdmin(admin.ModelAdmin):
    list_display = ("id", "title_english", "title_spanish", "genre", "release_year", "author", "external_rating", "external_votes", "tmdb_id", "created_at")
    list_filter = (MovieGenreFilter, MovieYearFilter, "created_at", MovieAuthorFilter)
    list_select_related = ("author",)
    show_full_result_count = False
    show_facets = admin.ShowFacets.NEVER
    search_fields = ("id", "title_english", "title_spanish", "director", "genre", "cast_members", "tmdb_id")
    readonly_fields = ("created_at", "updated_at", "trailer_checked_at",
                       "reccool_average", "reccool_ratings_count", "overall_rating")
    fieldsets = (
        (
            "Información principal",
            {
                "fields": (
                    "author",
                    "title_english",
                    "title_spanish",
                    "type",
                    "genre",
                    "release_year",
                    "director",
                    "cast_members",
                    "synopsis",
                    "synopsis_es",
                )
            },
        ),
        (
            "Datos externos",
            {
                "fields": (
                    "external_rating",
                    "external_votes",
                    "tmdb_id",
                    "image",
                )
            },
        ),
        (
            "Trailers",
            {
                "fields": (
                    "trailer_es_key",
                    "trailer_en_key",
                    "trailer_checked_at",
                )
            },
        ),
        ("Calificaciones de RecCool", {
            "fields": ("reccool_average", "reccool_ratings_count", "overall_rating"),
        }),
        ("Auditoría", {"fields": ("created_at", "updated_at")}),
    )

    def get_ordering(self, request):
        # Keep the existing ordering for autocomplete and other admin views.
        match = request.resolver_match
        if match and match.url_name == "core_movie_changelist":
            return ("-pk",)
        return super().get_ordering(request)

    def get_object(self, request, object_id, from_field=None):
        obj = super().get_object(request, object_id, from_field)
        if obj is None:
            return None
        # Apply the unchanged rating formula only after selecting one movie.
        return self.get_queryset(request).filter(pk=obj.pk).with_display_rating().get()

    @admin.display(description="Promedio RecCool", empty_value="—")
    def reccool_average(self, obj):
        value = getattr(obj, "real_ratings_avg", None)
        return None if value is None else f"{value:.1f}"

    @admin.display(description="Número de calificaciones RecCool")
    def reccool_ratings_count(self, obj):
        return getattr(obj, "real_ratings_count", 0)

    @admin.display(description="Calificación general", empty_value="—")
    def overall_rating(self, obj):
        value = getattr(obj, "display_rating", None)
        return None if value is None else f"{value:.1f}"


class MovieRatingAdminForm(forms.ModelForm):
    class Meta:
        model = MovieRating
        fields = "__all__"
        widgets = {
            "score": forms.NumberInput(attrs={"min": 1, "max": 10, "step": 1}),
        }
        help_texts = {
            "score": "Calificación de 1 a 10.",
        }


@admin.register(MovieRating)
class MovieRatingAdmin(admin.ModelAdmin):
    form = MovieRatingAdminForm
    list_display = ("id", "user", "movie", "movie_genre", "score", "created_at", "updated_at")
    list_filter = ("score", "created_at", "updated_at")
    search_fields = ("user__username", "movie__title_english", "movie__title_spanish")
    autocomplete_fields = ("user", "movie")
    list_select_related = ("movie", "user")
    ordering = ("-created_at",)

    @admin.display(description="Género")
    def movie_genre(self, obj):
        return obj.movie.genre or "—"


@admin.register(UserTasteProfile)
class UserTasteProfileAdmin(admin.ModelAdmin):
    list_display = ("id", "user", "ratings_count", "last_updated_at")
    search_fields = ("user__username",)
    list_filter = ("last_updated_at",)
    autocomplete_fields = ("user",)
    list_select_related = ("user",)


class PreferenceDistributionAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "user",
        "ratings_count",
        "score",
        "count_1",
        "count_10",
    )
    list_filter = ("score", "ratings_count")
    search_fields = ("user__username",)
    autocomplete_fields = ("user",)
    list_select_related = ("user",)


@admin.register(UserGenrePreference)
class UserGenrePreferenceAdmin(PreferenceDistributionAdmin):
    list_display = ("id", "user", "genre", "ratings_count", "score", "count_1", "count_10")
    search_fields = ("user__username", "genre")
    list_filter = ("genre", "score", "ratings_count")


@admin.register(UserTypePreference)
class UserTypePreferenceAdmin(PreferenceDistributionAdmin):
    list_display = ("id", "user", "content_type", "ratings_count", "score", "count_1", "count_10")
    search_fields = ("user__username", "content_type")
    list_filter = ("content_type", "score", "ratings_count")


@admin.register(UserDirectorPreference)
class UserDirectorPreferenceAdmin(PreferenceDistributionAdmin):
    list_display = ("id", "user", "director", "ratings_count", "score", "count_1", "count_10")
    search_fields = ("user__username", "director")
    list_filter = ("director", "score", "ratings_count")


class ProfileAdminForm(forms.ModelForm):
    def clean_birth_date(self):
        birth_date = self.cleaned_data["birth_date"]
        age = calculate_age_from_birth_date(birth_date)
        if age is not None and age < 13:
            raise forms.ValidationError("The user must be at least 13 years old.")
        return birth_date


@admin.register(Profile)
class ProfileAdmin(admin.ModelAdmin):
    form = ProfileAdminForm
    list_display = ("id", "user", "is_public", "visibility", "friend_requests_restricted")
    search_fields = ("user__username",)
    list_filter = ("is_public", "visibility", "friend_requests_restricted")
    autocomplete_fields = ("user",)


    def get_readonly_fields(self, request, obj=None):
        fields = ["birth_date_locked"]
        if obj:
            fields.append("user")
            if obj.birth_date_locked:
                fields.append("birth_date")
            if obj.requires_minor_privacy:
                fields.extend(Profile.MINOR_PRIVACY)
        return fields

    def get_deleted_objects(self, objs, request):
        deleted, counts, permissions, protected = super().get_deleted_objects(objs, request)
        protected.extend(str(obj) for obj in objs if obj.birth_date_locked)
        return deleted, counts, permissions, protected

    def save_model(self, request, obj, form, change):
        if "birth_date" in form.changed_data and obj.birth_date is not None:
            obj.birth_date_locked = True
        super().save_model(request, obj, form, change)


@admin.register(PendingUserRegistration)
class PendingUserRegistrationAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "username",
        "email",
        "created_at",
        "expires_at",
        "token_preview",
        "status",
        "confirmed_at",
    )
    search_fields = ("username", "email", "token")
    list_filter = ("created_at", "expires_at", "confirmed_at")
    readonly_fields = (
        "token",
        "token_preview",
        "created_at",
        "expires_at",
        "confirmed_at",
        "status",
    )

    def get_readonly_fields(self, request, obj=None):
        fields = super().get_readonly_fields(request, obj)
        return (*fields, "birth_date") if obj else fields

    @admin.display(description="Token parcial")
    def token_preview(self, obj):
        if not obj.token:
            return "—"
        return f"{obj.token[:8]}…{obj.token[-6:]}"

    @admin.display(description="Estado")
    def status(self, obj):
        if obj.is_confirmed:
            return "Confirmado"
        if obj.is_expired():
            return "Expirado"
        return "Pendiente"


@admin.register(PendingEmailChange)
class PendingEmailChangeAdmin(admin.ModelAdmin):
    list_display = ("id", "user", "new_email", "created_at", "expires_at", "status")
    search_fields = ("user__username", "new_email")
    list_filter = ("created_at", "expires_at", "confirmed_at", "invalidated_at")
    readonly_fields = (
        "user", "new_email", "token_hash", "created_at", "expires_at",
        "confirmed_at", "invalidated_at",
    )

    @admin.display(description="Estado")
    def status(self, obj):
        if obj.confirmed_at:
            return "Confirmado"
        if obj.invalidated_at or obj.expires_at <= timezone.now():
            return "Inválido"
        return "Pendiente"


@admin.register(UserVisibilityBlock)
class UserVisibilityBlockAdmin(admin.ModelAdmin):
    list_display = ("id", "owner", "blocked_user", "created_at")
    search_fields = ("owner__username", "blocked_user__username")
    autocomplete_fields = ("owner", "blocked_user")


@admin.register(AppBranding)
class AppBrandingAdmin(admin.ModelAdmin):
    list_display = ("id", "app_name", "is_active", "updated_at")
    list_filter = ("is_active", "updated_at")
    search_fields = ("app_name",)
    readonly_fields = (
        "updated_at",
        "default_logo_preview",
        "login_logo_preview",
        "signup_logo_preview",
        "feed_logo_preview",
        "movie_detail_logo_preview",
        "profile_feed_logo_preview",
        "visited_profile_logo_preview",
        "personal_data_logo_preview",
        "privacy_security_logo_preview",
        "poster_placeholder_preview",
    )
    fieldsets = (
        ("General", {"fields": ("app_name", "is_active", "updated_at")}),
        ("Default logo", {"fields": ("default_logo", "default_logo_preview")}),
        (
            "Screen logos",
            {
                "fields": (
                    ("login_logo", "login_logo_preview"),
                    ("signup_logo", "signup_logo_preview"),
                    ("feed_logo", "feed_logo_preview"),
                    ("movie_detail_logo", "movie_detail_logo_preview"),
                    ("profile_feed_logo", "profile_feed_logo_preview"),
                    ("visited_profile_logo", "visited_profile_logo_preview"),
                    ("personal_data_logo", "personal_data_logo_preview"),
                    ("privacy_security_logo", "privacy_security_logo_preview"),
                )
            },
        ),
        (
            "Poster placeholder",
            {"fields": ("poster_placeholder", "poster_placeholder_preview")},
        ),
    )


    def has_add_permission(self, request):
        has_permission = super().has_add_permission(request)
        if not has_permission:
            return False
        return not AppBranding.objects.exists()

    def _render_image_preview(self, image_field):
        if not image_field:
            return "—"
        return format_html(
            '<img src="{}" style="max-height: 64px; max-width: 220px; border-radius: 8px;" />',
            image_field.url,
        )

    @admin.display(description="Preview")
    def default_logo_preview(self, obj):
        return self._render_image_preview(obj.default_logo)

    @admin.display(description="Preview")
    def login_logo_preview(self, obj):
        return self._render_image_preview(obj.login_logo)

    @admin.display(description="Preview")
    def signup_logo_preview(self, obj):
        return self._render_image_preview(obj.signup_logo)

    @admin.display(description="Preview")
    def feed_logo_preview(self, obj):
        return self._render_image_preview(obj.feed_logo)

    @admin.display(description="Preview")
    def movie_detail_logo_preview(self, obj):
        return self._render_image_preview(obj.movie_detail_logo)

    @admin.display(description="Preview")
    def profile_feed_logo_preview(self, obj):
        return self._render_image_preview(obj.profile_feed_logo)

    @admin.display(description="Preview")
    def visited_profile_logo_preview(self, obj):
        return self._render_image_preview(obj.visited_profile_logo)

    @admin.display(description="Preview")
    def personal_data_logo_preview(self, obj):
        return self._render_image_preview(obj.personal_data_logo)

    @admin.display(description="Preview")
    def privacy_security_logo_preview(self, obj):
        return self._render_image_preview(obj.privacy_security_logo)

    @admin.display(description="Preview")
    def poster_placeholder_preview(self, obj):
        return self._render_image_preview(obj.poster_placeholder)


@admin.register(VideoComment)
class VideoCommentAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "user",
        "movie",
        "duration_seconds",
        "mime_type",
        "file_size",
        "is_hidden",
        "created_at",
    )
    list_filter = ("is_hidden", "mime_type", "created_at")
    search_fields = ("user__username", "movie__title_spanish", "movie__title_english")
    readonly_fields = (
        "user",
        "movie",
        "created_at",
        "updated_at",
        "file_size",
        "duration_seconds",
        "mime_type",
    )
    list_select_related = ("user", "movie")

    @admin.display(description="Video object")
    def video_object_name(self, obj):
        return obj.video.name

    def has_add_permission(self, request):
        return settings.REACTION_VIDEO_UPLOADS_ENABLED and super().has_add_permission(request)

    def get_readonly_fields(self, request, obj=None):
        if obj and "video" in (self.get_exclude(request, obj) or ()):
            return (*self.readonly_fields, "video_object_name")
        return self.readonly_fields

    def get_exclude(self, request, obj=None):
        excluded = super().get_exclude(request, obj)
        is_protected = obj and (obj.video.name or "").startswith(PRIVATE_VIDEO_PREFIX)
        if not settings.REACTION_VIDEO_UPLOADS_ENABLED or is_protected:
            return (*(excluded or ()), "video")
        return excluded

    def get_queryset(self, request):
        return super().get_queryset(request).select_related("user", "movie")

    def delete_model(self, request, obj):
        obj.delete()

    def delete_queryset(self, request, queryset):
        for obj in queryset.select_related("user", "movie"):
            obj.delete()


@admin.register(ContentReport)
class ContentReportAdmin(admin.ModelAdmin):
    list_display = (
        "id", "reporter", "reported_user", "content_type", "object_id",
        "reason", "status", "created_at", "reviewed_at", "reviewed_by",
    )
    list_filter = ("status", "reason", "content_type", "created_at")
    search_fields = ("reporter__username", "reported_user__username")
    readonly_fields = (
        "reporter", "reported_user", "content_type", "object_id", "reason",
        "details", "created_at", "reviewed_at", "reviewed_by",
    )
    list_select_related = ("reporter", "reported_user", "reviewed_by")

    def formfield_for_foreignkey(self, db_field, request, **kwargs):
        if db_field.name == "reviewed_by":
            kwargs["queryset"] = get_user_model().objects.filter(
                Q(is_staff=True) | Q(is_superuser=True)
            )
        return super().formfield_for_foreignkey(db_field, request, **kwargs)

    def save_model(self, request, obj, form, change):
        previous_status = None
        if change and obj.pk:
            previous_status = ContentReport.objects.only("status").get(pk=obj.pk).status

        status_changed = change and "status" in form.changed_data
        if status_changed and previous_status == ContentReport.Status.PENDING and obj.status == ContentReport.Status.UNDER_REVIEW:
            if obj.reviewed_by_id is None and (request.user.is_staff or request.user.is_superuser):
                obj.reviewed_by = request.user
        elif (
            status_changed
            and previous_status == ContentReport.Status.UNDER_REVIEW
            and obj.status in {ContentReport.Status.RESOLVED, ContentReport.Status.REJECTED}
            and obj.reviewed_at is None
        ):
            obj.reviewed_at = timezone.now()
        super().save_model(request, obj, form, change)


@admin.register(StreamingProviderLink)
class StreamingProviderLinkAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "provider_name",
        "provider_id",
        "country_code",
        "content_type",
        "tmdb_id",
        "movie",
        "monetization_type",
        "is_active",
        "last_verified_at",
        "updated_at",
    )
    list_filter = ("country_code", "content_type", "monetization_type", "is_active")
    search_fields = (
        "provider_name",
        "provider_id",
        "country_code",
        "tmdb_id",
        "imdb_id",
        "landing_url",
        "direct_url",
        "affiliate_url",
        "movie__title_english",
        "movie__title_spanish",
    )
    readonly_fields = ("created_at", "updated_at")

import os
from copy import copy
import re
import uuid
import secrets
import hashlib
import unicodedata
from datetime import date, timedelta

from django.conf import settings
from django.db import models, router, transaction
from django.contrib.auth.models import User
from django.core.cache import cache
from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.core.validators import MinValueValidator, MaxValueValidator
from django.db.models import Avg, Count, OuterRef, Subquery, IntegerField, FloatField, Case, When, F, Value, CharField, Exists
from django.db.models.functions import Cast
from django.db.models import Q
from django.db.models.functions import Coalesce
from django.contrib.postgres.indexes import GinIndex, OpClass
from django.contrib.postgres.search import SearchVectorField
from django.utils import timezone

from .video_storage import PRIVATE_VIDEO_PREFIX, video_comment_storage


EMAIL_CONFIRMATION_TTL = timedelta(hours=24)
ACCOUNT_DELETION_TTL = timedelta(hours=24)


def calculate_age_from_birth_date(birth_date):
    if birth_date is None:
        return None
    today = date.today()
    return today.year - birth_date.year - (
        (today.month, today.day) < (birth_date.month, birth_date.day)
    )


def requires_minor_privacy(birth_date):
    age = calculate_age_from_birth_date(birth_date)
    return age is not None and age < 18


def normalize_email_address(value):
    return (value or "").strip().lower()


def normalize_movie_search_text(value):
    if value is None:
        return ""

    without_accents = "".join(
        char
        for char in unicodedata.normalize("NFKD", str(value))
        if not unicodedata.combining(char)
    )
    lowered = without_accents.lower()
    cleaned = "".join(char if char.isalnum() else " " for char in lowered)
    return re.sub(r"\s+", " ", cleaned).strip()


def build_movie_search_fields(movie):
    return {
        "title_english_search": normalize_movie_search_text(movie.title_english),
        "title_spanish_search": normalize_movie_search_text(movie.title_spanish),
        "director_search": normalize_movie_search_text(movie.director),
        "cast_members_search": normalize_movie_search_text(movie.cast_members),
    }


def build_genre_key(value):
    if value is None:
        return None

    genres = sorted({part.strip() for part in str(value).split(",") if part and part.strip()})
    if not genres:
        return None
    return "|".join(genres)


def video_comment_upload_to(instance, filename):
    extension = os.path.splitext(filename or "")[1].lower()
    if extension not in {".mp4", ".mov", ".webm"}:
        extension = ".mp4"
    movie_id = instance.movie_id or "unassigned_movie"
    user_id = instance.user_id or "unassigned_user"
    prefix = PRIVATE_VIDEO_PREFIX if settings.PROTECTED_REACTION_VIDEOS else "video_comments/"
    return f"{prefix}{movie_id}/{user_id}/{uuid.uuid4().hex}{extension}"

class PostQuerySet(models.QuerySet):

    def feed_following(self, user):
        following_users = User.objects.filter(
            followers__follower=user
        )
        return (
            self.filter(Q(author=user) | Q(author__in=following_users))
            .order_by("-created_at")
        )

    def feed_discover(self):
        return (
            self.with_rating_stats()
            .with_comment_stats()
            .filter(ratings_count__gt=0)
            .order_by('-avg_rating')
        )
    
    def with_my_rating(self, user):
        from .models import Rating  

        if not user or not user.is_authenticated:
            return self.annotate(my_rating=models.Value(None, output_field=IntegerField()))

        return self.annotate(
            my_rating=Subquery(
                Rating.objects.filter(
                    post_id=OuterRef("pk"),
                    user_id=user.id,
                ).values("score")[:1]
            )
        )
        
    def with_rating_stats(self):
        return self.annotate(
            avg_rating=Avg("ratings__score"),
            ratings_count=Count("ratings", distinct=True),
        )
    
    def with_comment_stats(self):
        return self.annotate(
            comments_count=Count("comments", distinct=True),
        )
    
class Post(models.Model):
    author = models.ForeignKey(User, on_delete=models.CASCADE, related_name="posts")
    text = models.CharField(max_length=300)
    image = models.ImageField(upload_to='posts/', null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    objects = PostQuerySet.as_manager()

    def average_rating(self):
        ratings = self.ratings.all()
        if ratings.exists():
            return sum(r.score for r in ratings) / ratings.count()
        return 0

    def __str__(self):
        return f"{self.author.username} - {self.text[:30]}"


class MovieQuerySet(models.QuerySet):
    RANKING_CONFIDENCE_THRESHOLD = 5000.0
    DISPLAY_RATING_THRESHOLD = 100.0

    def with_rating_stats(self):
        return self.annotate(
            real_ratings_count=Count("movie_ratings", distinct=True),
            real_ratings_avg=Avg("movie_ratings__score"),
        )

    def with_rating_signals(self):
        required_annotations = {
            "real_ratings_count",
            "real_ratings_avg",
            "_external_rating_float",
            "_real_ratings_avg_float",
            "_external_rating_for_mix",
            "_real_ratings_count_float",
            "_external_votes_float",
        }
        if required_annotations.issubset(self.query.annotations):
            return self

        qs = self
        if {"real_ratings_count", "real_ratings_avg"}.difference(self.query.annotations):
            qs = qs.with_rating_stats()

        return qs.annotate(
            _external_rating_float=Cast("external_rating", FloatField()),
            _real_ratings_avg_float=Coalesce(F("real_ratings_avg"), Value(0.0), output_field=FloatField()),
            _external_rating_for_mix=Coalesce(Cast("external_rating", FloatField()), Value(0.0), output_field=FloatField()),
            _real_ratings_count_float=Cast(F("real_ratings_count"), FloatField()),
            _external_votes_float=Cast(F("external_votes"), FloatField()),
        )

    def with_my_rating(self, user):
        if not user or not user.is_authenticated:
            return self.annotate(my_rating=Value(None, output_field=IntegerField()))

        return self.annotate(
            my_rating=Subquery(
                MovieRating.objects.filter(
                    movie_id=OuterRef("pk"),
                    user_id=user.id,
                ).values("score")[:1]
            )
        )

    def with_in_my_list(self, user):
        if not user or not user.is_authenticated:
            return self.annotate(is_in_my_list=Value(False))

        return self.annotate(
            is_in_my_list=Exists(
                MovieListItem.objects.filter(
                    user_id=user.id,
                    movie_id=OuterRef("pk"),
                )
            )
        )

    def with_in_my_recommendations(self, user):
        if not user or not user.is_authenticated:
            return self.annotate(is_in_my_recommendations=Value(False))

        return self.annotate(
            is_in_my_recommendations=Exists(
                MovieRecommendationItem.objects.filter(
                    user_id=user.id,
                    movie_id=OuterRef("pk"),
                )
            )
        )

    def with_following_rating_stats(self, user):
        if not user or not user.is_authenticated:
            return self.annotate(
                following_avg_rating=Value(None, output_field=FloatField()),
                following_ratings_count=Value(0, output_field=IntegerField()),
            )
        return self.with_following_rating_stats_for_user_id(user.id)

    def with_following_rating_stats_for_user_id(self, user_id):
        if not user_id:
            return self.annotate(
                following_avg_rating=Value(None, output_field=FloatField()),
                following_ratings_count=Value(0, output_field=IntegerField()),
            )

        followed_user_ids = Follow.objects.filter(
            follower_id=user_id,
        ).exclude(
            following_id=user_id,
        ).values("following_id")

        following_ratings = MovieRating.objects.filter(
            movie_id=OuterRef("pk"),
            user_id__in=followed_user_ids,
        ).values("movie_id")

        following_avg_subquery = following_ratings.annotate(
            avg_score=Avg("score"),
        ).values("avg_score")[:1]
        following_count_subquery = following_ratings.annotate(
            total=Count("id"),
        ).values("total")[:1]

        return self.annotate(
            following_avg_rating=Subquery(following_avg_subquery, output_field=FloatField()),
            following_ratings_count=Coalesce(
                Subquery(following_count_subquery, output_field=IntegerField()),
                Value(0),
            ),
        )

    def with_display_rating(self):
        return self.with_rating_signals().annotate(
            display_rating=Case(
                When(real_ratings_count=0, then=F("_external_rating_float")),
                When(real_ratings_count__gte=self.DISPLAY_RATING_THRESHOLD, then=F("_real_ratings_avg_float")),
                default=(
                    (
                        F("_external_rating_for_mix")
                        * (Value(self.DISPLAY_RATING_THRESHOLD) - F("_real_ratings_count_float"))
                    ) + (
                        F("_real_ratings_avg_float") * F("_real_ratings_count_float")
                    )
                ) / Value(self.DISPLAY_RATING_THRESHOLD),
                output_field=FloatField(),
            )
        )

    def with_comment_stats(self):
        comments_count_subquery = (
            Comment.objects.filter(movie_id=OuterRef("pk"))
            .exclude(visibility=Comment.VISIBILITY_PUBLIC, is_hidden=True)
            .values("movie_id")
            .annotate(total=Count("id"))
            .values("total")[:1]
        )
        return self.annotate(
            comments_count=Coalesce(Subquery(comments_count_subquery, output_field=IntegerField()), Value(0)),
        )

    def with_ranking_scores(self):
        threshold = self.RANKING_CONFIDENCE_THRESHOLD
        return self.with_rating_signals().annotate(
            _ranking_primary_quality=Case(
                When(real_ratings_count__gte=threshold, then=F("_real_ratings_avg_float")),
                When(external_votes__gte=threshold, then=Coalesce(F("_external_rating_float"), F("_real_ratings_avg_float"))),
                When(real_ratings_count__gte=F("external_votes"), then=Coalesce(F("_real_ratings_avg_float"), F("_external_rating_float"), Value(0.0))),
                default=Coalesce(F("_external_rating_float"), F("_real_ratings_avg_float"), Value(0.0)),
                output_field=FloatField(),
            ),
            _ranking_primary_votes=Case(
                When(real_ratings_count__gte=threshold, then=F("_real_ratings_count_float")),
                When(external_votes__gte=threshold, then=F("_external_votes_float")),
                When(real_ratings_count__gte=F("external_votes"), then=F("_real_ratings_count_float")),
                default=F("_external_votes_float"),
                output_field=FloatField(),
            ),
        ).annotate(
            ranking_confidence_score=Case(
                When(_ranking_primary_votes__gte=threshold, then=Value(1.0)),
                default=F("_ranking_primary_votes") / Value(threshold * 2.0),
                output_field=FloatField(),
            ),
            ranking_quality_score=F("_ranking_primary_quality") * Case(
                When(_ranking_primary_votes__gte=threshold, then=Value(1.0)),
                default=F("_ranking_primary_votes") / Value(threshold * 2.0),
                output_field=FloatField(),
            ),
        )

    def feed_for_user(self, user, include_recommendation_score=True, include_my_rating=True):
        qs = self.with_display_rating().with_ranking_scores().annotate(
            recency_score=Coalesce(Cast("release_year", FloatField()), Value(0.0)) / Value(1000.0),
        )
        if include_my_rating:
            qs = qs.with_my_rating(user)
        if not include_recommendation_score:
            return qs.annotate(
                recommendation_score=(
                    F("ranking_quality_score") * Value(1.20)
                    + F("ranking_confidence_score") * Value(0.80)
                    + F("recency_score") * Value(0.05)
                )
            )

        genre_score_subquery = UserGenrePreference.objects.filter(
            user_id=user.id,
            genre=OuterRef("genre_key"),
        ).values("score")[:1]
        genre_count_subquery = UserGenrePreference.objects.filter(
            user_id=user.id,
            genre=OuterRef("genre_key"),
        ).values("ratings_count")[:1]
        director_score_subquery = UserDirectorPreference.objects.filter(
            user_id=user.id,
            director=OuterRef("director"),
        ).values("score")[:1]
        director_count_subquery = UserDirectorPreference.objects.filter(
            user_id=user.id,
            director=OuterRef("director"),
        ).values("ratings_count")[:1]
        type_score_subquery = UserTypePreference.objects.filter(
            user_id=user.id,
            content_type=OuterRef("type"),
        ).values("score")[:1]
        type_count_subquery = UserTypePreference.objects.filter(
            user_id=user.id,
            content_type=OuterRef("type"),
        ).values("ratings_count")[:1]

        return qs.annotate(
            genre_combo_score=Coalesce(Cast(Subquery(genre_score_subquery), FloatField()), Value(0.0)),
            director_score=Coalesce(Cast(Subquery(director_score_subquery), FloatField()), Value(0.0)),
            type_score=Coalesce(Cast(Subquery(type_score_subquery), FloatField()), Value(0.0)),
            genre_pref_ratings_count=Coalesce(Cast(Subquery(genre_count_subquery), FloatField()), Value(0.0)),
            director_pref_ratings_count=Coalesce(Cast(Subquery(director_count_subquery), FloatField()), Value(0.0)),
            type_pref_ratings_count=Coalesce(Cast(Subquery(type_count_subquery), FloatField()), Value(0.0)),
        ).annotate(
            genre_pref_confidence=Case(
                When(genre_pref_ratings_count__gte=8.0, then=Value(1.0)),
                default=F("genre_pref_ratings_count") / Value(8.0),
                output_field=FloatField(),
            ),
            director_pref_confidence=Case(
                When(director_pref_ratings_count__gte=5.0, then=Value(1.0)),
                default=F("director_pref_ratings_count") / Value(5.0),
                output_field=FloatField(),
            ),
            type_pref_confidence=Case(
                When(type_pref_ratings_count__gte=4.0, then=Value(1.0)),
                default=F("type_pref_ratings_count") / Value(4.0),
                output_field=FloatField(),
            ),
        ).annotate(
            user_affinity_score=(
                F("genre_combo_score") * F("genre_pref_confidence") * Value(0.72)
                + F("type_score") * F("type_pref_confidence") * Value(0.18)
                + F("director_score") * F("director_pref_confidence") * Value(0.10)
            )
        ).annotate(
            recommendation_score=(
                F("user_affinity_score") * Value(0.65)
                + F("ranking_quality_score") * Value(0.45)
                + F("ranking_confidence_score") * Value(0.55)
                + F("recency_score") * Value(0.04)
            )
        )


class Movie(models.Model):
    MOVIE = "movie"
    SERIES = "series"
    TYPE_CHOICES = [
        (MOVIE, "Movie"),
        (SERIES, "Series"),
    ]

    # Catalog entries are shared resources, not user UGC.  If the importing
    # account is erased, retain the movie without retaining an identity link.
    author = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        related_name="movies",
        null=True,
        blank=True,
    )
    title_english = models.CharField(max_length=255)
    title_spanish = models.CharField(max_length=255, null=True, blank=True)
    type = models.CharField(max_length=10, choices=TYPE_CHOICES, null=True, blank=True)
    genre = models.CharField(max_length=100, null=True, blank=True)
    genre_key = models.CharField(max_length=100, null=True, blank=True, db_index=True)
    release_year = models.PositiveIntegerField(null=True, blank=True)
    director = models.CharField(max_length=255, null=True, blank=True)
    cast_members = models.TextField(null=True, blank=True)
    title_english_search = models.TextField(default="", blank=True)
    title_spanish_search = models.TextField(default="", blank=True)
    director_search = models.TextField(default="", blank=True)
    cast_members_search = models.TextField(default="", blank=True)
    search_vector = SearchVectorField(null=True)
    synopsis = models.TextField(blank=True, default="")
    synopsis_es = models.TextField(blank=True, null=True)
    external_rating = models.DecimalField(max_digits=3, decimal_places=1, null=True, blank=True)
    external_votes = models.PositiveIntegerField(default=0)
    tmdb_id = models.PositiveIntegerField(null=True, blank=True, db_index=True)
    tmdb_lookup_status = models.CharField(max_length=20, blank=True, default="")
    tmdb_lookup_checked_at = models.DateTimeField(null=True, blank=True)
    tmdb_lookup_error = models.CharField(max_length=255, blank=True, default="")
    trailer_es_key = models.CharField(max_length=255, null=True, blank=True)
    trailer_en_key = models.CharField(max_length=255, null=True, blank=True)
    trailer_checked_at = models.DateTimeField(null=True, blank=True)
    image = models.URLField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    objects = MovieQuerySet.as_manager()

    class Meta:
        ordering = ["-created_at"]
        constraints = [
            models.UniqueConstraint(fields=["type", "tmdb_id"], name="movie_type_tmdb_id_uniq"),
        ]
        indexes = [
            models.Index(fields=["-external_votes", "-release_year", "-id"], name="movie_votes_year_id_idx"),
            models.Index(fields=["-release_year", "-external_votes", "-id"], name="movie_year_votes_id_idx"),
            models.Index(fields=["type", "release_year", "id"], name="movie_type_year_id_idx"),
            models.Index(fields=["genre_key", "type", "release_year", "id"], name="movie_genre_type_year_id_idx"),
            models.Index(fields=["title_english", "release_year", "id"], name="movie_title_en_auto_idx"),
            models.Index(fields=["title_spanish", "release_year", "id"], name="movie_title_es_auto_idx"),
            models.Index(fields=["release_year", "id"], name="movie_year_auto_idx"),
            GinIndex(OpClass("title_english", name="gin_trgm_ops"), name="movie_title_en_trgm_idx"),
            GinIndex(OpClass("title_spanish", name="gin_trgm_ops"), name="movie_title_es_trgm_idx"),
            GinIndex(OpClass("director", name="gin_trgm_ops"), name="movie_director_trgm_idx"),
            GinIndex(OpClass("genre", name="gin_trgm_ops"), name="movie_genre_trgm_idx"),
            GinIndex(OpClass("cast_members", name="gin_trgm_ops"), name="movie_cast_trgm_idx"),
            GinIndex(OpClass("title_english_search", name="gin_trgm_ops"), name="movie_title_en_search_trgm_idx"),
            GinIndex(OpClass("title_spanish_search", name="gin_trgm_ops"), name="movie_title_es_search_trgm_idx"),
            GinIndex(OpClass("director_search", name="gin_trgm_ops"), name="movie_director_search_trgm_idx"),
            GinIndex(OpClass("cast_members_search", name="gin_trgm_ops"), name="movie_cast_search_trgm_idx"),
            GinIndex(fields=["search_vector"], name="movie_search_vector_gin_idx"),
        ]

    SEARCH_FIELD_SOURCES = {
        "title_english": "title_english_search",
        "title_spanish": "title_spanish_search",
        "director": "director_search",
        "cast_members": "cast_members_search",
    }

    def populate_search_fields(self):
        for field_name, value in build_movie_search_fields(self).items():
            setattr(self, field_name, value)

    def save(self, *args, **kwargs):
        self.genre_key = build_genre_key(self.genre)
        self.populate_search_fields()

        update_fields = kwargs.get("update_fields")
        if update_fields is not None:
            update_fields = set(update_fields)
            if "genre" in update_fields:
                update_fields.add("genre_key")
            changed_search_sources = update_fields.intersection(self.SEARCH_FIELD_SOURCES)
            for source_field in changed_search_sources:
                update_fields.add(self.SEARCH_FIELD_SOURCES[source_field])
            kwargs["update_fields"] = update_fields

        super().save(*args, **kwargs)

    def __str__(self):
        if self.release_year:
            return f"{self.title_english} ({self.release_year})"
        return self.title_english


class StreamingProviderLink(models.Model):
    class MonetizationType(models.TextChoices):
        NONE = "none", "None"
        AFFILIATE = "affiliate", "Affiliate"
        CPA = "cpa", "CPA"
        CPL = "cpl", "CPL"
        CUSTOM = "custom", "Custom"

    provider_id = models.PositiveIntegerField(db_index=True)
    provider_name = models.CharField(max_length=255)
    country_code = models.CharField(max_length=2, db_index=True)
    movie = models.ForeignKey(
        Movie,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="streaming_provider_links",
    )
    tmdb_id = models.PositiveIntegerField(null=True, blank=True, db_index=True)
    imdb_id = models.CharField(max_length=20, null=True, blank=True, db_index=True)
    content_type = models.CharField(
        max_length=10,
        choices=[("movie", "Movie"), ("tv", "TV")],
        default="movie",
    )
    landing_url = models.URLField(max_length=1000, blank=True, default="")
    direct_url = models.URLField(max_length=1000, blank=True, default="")
    affiliate_url = models.URLField(max_length=1000, blank=True, default="")
    is_active = models.BooleanField(default=True)
    monetization_type = models.CharField(
        max_length=20,
        choices=MonetizationType.choices,
        default=MonetizationType.AFFILIATE,
    )
    notes = models.TextField(blank=True)
    last_verified_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["provider_name", "country_code", "provider_id"]
        indexes = [
            models.Index(
                fields=["provider_id", "country_code", "is_active"],
                name="spl_prov_ctry_idx",
            ),
            models.Index(
                fields=["provider_id", "country_code", "tmdb_id", "is_active"],
                name="spl_prov_ctry_tmdb_idx",
            ),
        ]

    def save(self, *args, **kwargs):
        if self.country_code:
            self.country_code = self.country_code.upper()
        if self.imdb_id == "":
            self.imdb_id = None
        super().save(*args, **kwargs)

    def __str__(self):
        return f"{self.provider_name} ({self.country_code})"


class MovieRating(models.Model):
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="movie_ratings")
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="movie_ratings")
    score = models.PositiveSmallIntegerField(validators=[MinValueValidator(1), MaxValueValidator(10)])
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "movie"], name="unique_rating_per_user_per_movie")
        ]
        indexes = [
            models.Index(fields=["movie", "user"], name="movierating_movie_user_idx"),
        ]

    def __str__(self):
        return f"MovieRating(user={self.user_id}, movie={self.movie_id}, score={self.score})"


class MovieListItem(models.Model):
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="movie_list_items")
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="saved_by_users")
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        constraints = [
            models.UniqueConstraint(fields=["user", "movie"], name="unique_movie_list_item_per_user")
        ]

    def __str__(self):
        return f"MovieListItem(user={self.user_id}, movie={self.movie_id})"


class MovieRecommendationItem(models.Model):
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="movie_recommendation_items")
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="recommended_by_users")
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        constraints = [
            models.UniqueConstraint(fields=["user", "movie"], name="unique_movie_recommendation_item_per_user")
        ]

    def __str__(self):
        return f"MovieRecommendationItem(user={self.user_id}, movie={self.movie_id})"


class MovieRecommendationHistory(models.Model):
    """Intervals of recommendation membership; pre-deployment history is partial."""
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="recommendation_history")
    movie = models.ForeignKey(Movie, on_delete=models.CASCADE, related_name="recommendation_history")
    started_at = models.DateTimeField(db_index=True)
    ended_at = models.DateTimeField(null=True, blank=True, db_index=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "movie"], condition=models.Q(ended_at__isnull=True), name="unique_open_recommendation"),
            models.CheckConstraint(condition=models.Q(ended_at__isnull=True) | models.Q(ended_at__gte=models.F("started_at")), name="recommendation_interval_valid"),
        ]


class ProfileFavoriteMovie(models.Model):
    SLOT_1 = 1
    SLOT_2 = 2
    SLOT_3 = 3
    SLOT_CHOICES = [
        (SLOT_1, "Slot 1"),
        (SLOT_2, "Slot 2"),
        (SLOT_3, "Slot 3"),
    ]

    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="profile_favorite_movies",
    )
    slot = models.PositiveSmallIntegerField(choices=SLOT_CHOICES)
    movie = models.ForeignKey(
        "Movie",
        on_delete=models.CASCADE,
        related_name="profile_favorite_slots",
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["slot", "id"]
        constraints = [
            models.UniqueConstraint(fields=["user", "slot"], name="unique_profile_favorite_slot_per_user"),
            models.UniqueConstraint(fields=["user", "movie"], name="unique_profile_favorite_movie_per_user"),
        ]

    def __str__(self):
        return f"ProfileFavoriteMovie(user={self.user_id}, slot={self.slot}, movie={self.movie_id})"


class WeeklyRecommendationSnapshot(models.Model):
    week_start = models.DateField()
    week_end = models.DateField()
    items_count = models.PositiveSmallIntegerField(default=0)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-week_start", "-id"]
        constraints = [
            models.UniqueConstraint(fields=["week_start", "week_end"], name="unique_weekly_recommendation_snapshot_window")
        ]

    def __str__(self):
        return f"WeeklyRecommendationSnapshot({self.week_start} -> {self.week_end})"


class WeeklyRecommendationItem(models.Model):
    snapshot = models.ForeignKey(
        "WeeklyRecommendationSnapshot",
        on_delete=models.CASCADE,
        related_name="items",
    )
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="weekly_recommendation_items")
    position = models.PositiveSmallIntegerField()
    genre = models.CharField(max_length=100, null=True, blank=True)
    weekly_score = models.DecimalField(max_digits=6, decimal_places=3)
    week_ratings_count = models.PositiveIntegerField(default=0)
    week_ratings_sum = models.DecimalField(max_digits=8, decimal_places=2, default=0)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["position", "id"]
        constraints = [
            models.UniqueConstraint(fields=["snapshot", "position"], name="unique_weekly_recommendation_position_per_snapshot"),
            models.UniqueConstraint(fields=["snapshot", "movie"], name="unique_weekly_recommendation_movie_per_snapshot"),
        ]

    def __str__(self):
        return f"WeeklyRecommendationItem(snapshot={self.snapshot_id}, movie={self.movie_id}, position={self.position})"


class UserTasteProfile(models.Model):
    user = models.OneToOneField(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="taste_profile",
    )
    ratings_count = models.PositiveIntegerField(default=0)
    last_updated_at = models.DateTimeField(auto_now=True)

    def __str__(self):
        return f"UserTasteProfile(user={self.user_id}, ratings_count={self.ratings_count})"


class PreferenceDistributionMixin(models.Model):
    count_1 = models.PositiveIntegerField(default=0)
    count_2 = models.PositiveIntegerField(default=0)
    count_3 = models.PositiveIntegerField(default=0)
    count_4 = models.PositiveIntegerField(default=0)
    count_5 = models.PositiveIntegerField(default=0)
    count_6 = models.PositiveIntegerField(default=0)
    count_7 = models.PositiveIntegerField(default=0)
    count_8 = models.PositiveIntegerField(default=0)
    count_9 = models.PositiveIntegerField(default=0)
    count_10 = models.PositiveIntegerField(default=0)
    ratings_count = models.PositiveIntegerField(default=0)
    score = models.DecimalField(max_digits=4, decimal_places=2, default=0)

    class Meta:
        abstract = True

    def get_distribution_counts(self):
        return [
            self.count_1,
            self.count_2,
            self.count_3,
            self.count_4,
            self.count_5,
            self.count_6,
            self.count_7,
            self.count_8,
            self.count_9,
            self.count_10,
        ]

    def recalculate_distribution_metrics(self):
        counts = self.get_distribution_counts()
        total = sum(counts)
        self.ratings_count = total
        if total == 0:
            self.score = 0
            return

        weighted_sum = sum((index + 1) * count for index, count in enumerate(counts))
        self.score = round(weighted_sum / total, 2)

    def save(self, *args, **kwargs):
        self.recalculate_distribution_metrics()
        super().save(*args, **kwargs)


class UserGenrePreference(PreferenceDistributionMixin):
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="genre_preferences",
    )
    genre = models.CharField(max_length=100)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "genre"], name="unique_user_genre_preference")
        ]

    def __str__(self):
        return f"UserGenrePreference(user={self.user_id}, genre={self.genre}, score={self.score})"


class UserTypePreference(PreferenceDistributionMixin):
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="type_preferences",
    )
    content_type = models.CharField(max_length=10, choices=Movie.TYPE_CHOICES)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "content_type"], name="unique_user_type_preference")
        ]

    def __str__(self):
        return f"UserTypePreference(user={self.user_id}, content_type={self.content_type}, score={self.score})"


class UserDirectorPreference(PreferenceDistributionMixin):
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="director_preferences",
    )
    director = models.CharField(max_length=255)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "director"], name="unique_user_director_preference")
        ]

    def __str__(self):
        return f"UserDirectorPreference(user={self.user_id}, director={self.director}, score={self.score})"


class UserDailyFeedPool(models.Model):
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="daily_feed_pools",
    )
    pool_date = models.DateField(db_index=True)
    pool_version = models.CharField(max_length=64, default="v1", db_index=True)
    expires_at = models.DateTimeField()
    rotation_seed = models.PositiveBigIntegerField(default=0)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "pool_date"], name="unique_user_daily_feed_pool"),
        ]
        indexes = [
            models.Index(fields=["user", "pool_date"], name="core_userda_user_id_e3c496_idx"),
            models.Index(fields=["expires_at"], name="core_userda_expires_46e93d_idx"),
        ]

    def __str__(self):
        return f"UserDailyFeedPool(user={self.user_id}, pool_date={self.pool_date})"


class UserDailyFeedCandidate(models.Model):
    pool = models.ForeignKey(
        "UserDailyFeedPool",
        on_delete=models.CASCADE,
        related_name="candidates",
    )
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="daily_feed_candidates")
    base_rank = models.PositiveIntegerField(default=0)
    base_score = models.FloatField(default=0.0)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["pool", "movie"], name="unique_movie_per_daily_pool"),
        ]
        indexes = [
            models.Index(fields=["pool", "base_rank"], name="core_userda_pool_id_640629_idx"),
            models.Index(fields=["pool", "-base_score"], name="core_userda_pool_id_5cc5e7_idx"),
            models.Index(fields=["movie"], name="core_userda_movie_i_148044_idx"),
        ]

    def __str__(self):
        return f"UserDailyFeedCandidate(pool={self.pool_id}, movie={self.movie_id}, rank={self.base_rank})"


class Rating(models.Model):
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="ratings")
    post = models.ForeignKey("Post", on_delete=models.CASCADE, related_name="ratings")
        
    RATING_CHOICES = [
    (1, '1 ⭐'),
    (2, '2 ⭐'),
    (3, '3 ⭐'),
    (4, '4 ⭐'),
    (5, '5 ⭐'),
    (6, '6 ⭐'),
    (7, '7 ⭐'),
    (8, '8 ⭐'),
    (9, '9 ⭐'),
    (10, '10 ⭐'),
    ]
    
    score = models.PositiveSmallIntegerField(choices=RATING_CHOICES)
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user", "post"], name="unique_rating_per_user_per_post")
        ]

class Follow(models.Model):
    follower = models.ForeignKey(
        User,
        related_name='following',
        on_delete=models.CASCADE
    )
    following = models.ForeignKey(
        User,
        related_name='followers',
        on_delete=models.CASCADE
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        unique_together = ('follower', 'following')
        constraints = [
            models.CheckConstraint(
                condition=~models.Q(follower=models.F("following")),
                name="follow_cannot_follow_self",
            ),
        ]

    def clean(self):
        if self.follower_id and self.following_id and self.follower_id == self.following_id:
            raise ValidationError({"following": "You cannot follow yourself."})

        if self.following_id:
            target_user = self.following if hasattr(self, "following") else User.objects.filter(pk=self.following_id).select_related("profile").first()
            profile = target_user.profile if target_user and hasattr(target_user, "profile") else None
            if profile and profile.visibility == Profile.Visibility.PRIVATE:
                raise ValidationError({"following": "You cannot follow a private profile."})

    def save(self, *args, **kwargs):
        self.full_clean()
        return super().save(*args, **kwargs)

    def __str__(self):
        return f"{self.follower.username} follows {self.following.username}"


class Friendship(models.Model):
    RESTRICTED_FRIENDSHIP_ERROR = "No se puede crear una amistad porque uno de los usuarios restringe solicitudes de amistad."

    STATUS_PENDING = "pending"
    STATUS_ACCEPTED = "accepted"
    STATUS_REJECTED = "rejected"
    STATUS_CANCELLED = "cancelled"
    STATUS_CHOICES = [
        (STATUS_PENDING, "Pending"),
        (STATUS_ACCEPTED, "Accepted"),
        (STATUS_REJECTED, "Rejected"),
        (STATUS_CANCELLED, "Cancelled"),
    ]

    requester = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="sent_friendship_requests",
    )
    user1 = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="friendships_as_user1",
    )
    user2 = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="friendships_as_user2",
    )
    status = models.CharField(max_length=10, choices=STATUS_CHOICES, default=STATUS_PENDING)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["user1", "user2"], name="unique_friendship_pair"),
            models.CheckConstraint(
                condition=~models.Q(user1=models.F("user2")),
                name="friendship_users_must_differ",
            ),
        ]
        ordering = ["-updated_at", "-created_at"]

    def clean(self):
        if self.user1_id and self.user2_id and self.user1_id == self.user2_id:
            raise ValidationError("A user cannot be friends with themselves.")

        if self.requester_id not in {self.user1_id, self.user2_id}:
            raise ValidationError({"requester": "Requester must belong to the friendship pair."})

        if (
            self.status in {self.STATUS_PENDING, self.STATUS_ACCEPTED}
            and self.friend_requests_restricted_for_pair()
        ):
            raise ValidationError(self.RESTRICTED_FRIENDSHIP_ERROR)

    def friend_requests_restricted_for_pair(self):
        user_ids = [user_id for user_id in (self.user1_id, self.user2_id) if user_id]
        if not user_ids:
            return False

        users_by_id = {}
        for field_name in ("user1", "user2"):
            user = self._state.fields_cache.get(field_name)
            if user is not None and user.pk in user_ids:
                users_by_id[user.pk] = user

        missing_user_ids = [user_id for user_id in user_ids if user_id not in users_by_id]
        if missing_user_ids:
            users_by_id.update({
                user.pk: user
                for user in User.objects.filter(pk__in=missing_user_ids).select_related("profile")
            })

        for user_id in user_ids:
            user = users_by_id.get(user_id)
            if user is None:
                continue
            try:
                if user.profile.friend_requests_restricted:
                    return True
            except ObjectDoesNotExist:
                continue

        return False

    def save(self, *args, **kwargs):
        if self.user1_id and self.user2_id and self.user1_id > self.user2_id:
            self.user1_id, self.user2_id = self.user2_id, self.user1_id
        self.full_clean()
        return super().save(*args, **kwargs)

    @classmethod
    def between(cls, user_a, user_b):
        if not user_a or not user_b:
            return cls.objects.none()
        user1_id, user2_id = sorted((user_a.id, user_b.id))
        return cls.objects.filter(user1_id=user1_id, user2_id=user2_id)

    def other_user(self, user):
        if user.id == self.user1_id:
            return self.user2
        if user.id == self.user2_id:
            return self.user1
        raise ValidationError("User does not belong to this friendship.")

    @property
    def recipient(self):
        return self.user2 if self.requester_id == self.user1_id else self.user1

    def __str__(self):
        return f"Friendship({self.user1_id}, {self.user2_id}, {self.status})"


class Profile(models.Model):
    class OnboardingStatus(models.TextChoices):
        PENDING = "pending", "Pending"
        IN_PROGRESS = "in_progress", "In progress"
        COMPLETED = "completed", "Completed"
        SKIPPED = "skipped", "Skipped"

    class GenderIdentity(models.TextChoices):
        MALE = "male", "Hombre"
        FEMALE = "female", "Mujer"
        NON_BINARY = "non_binary", "No binario"
        PREFER_NOT_TO_SAY = "prefer_not_to_say", "Prefiero no decirlo"

    class Visibility(models.TextChoices):
        PUBLIC = "public", "Public"
        PRIVATE = "private", "Private"

    MINOR_PRIVACY = {
        "is_public": False,
        "visibility": Visibility.PRIVATE,
        "birth_date_visible": False,
        "gender_identity_visible": False,
    }

    class StreamingCountry(models.TextChoices):
        AE = "AE", "United Arab Emirates"
        AR = "AR", "Argentina"
        AU = "AU", "Australia"
        BO = "BO", "Bolivia"
        BZ = "BZ", "Belice"
        CA = "CA", "Canadá"
        CL = "CL", "Chile"
        CO = "CO", "Colombia"
        CR = "CR", "Costa Rica"
        CU = "CU", "Cuba"
        DE = "DE", "Germany"
        DO = "DO", "República Dominicana"
        EC = "EC", "Ecuador"
        ES = "ES", "España"
        GT = "GT", "Guatemala"
        HN = "HN", "Honduras"
        MX = "MX", "México"
        NI = "NI", "Nicaragua"
        PA = "PA", "Panamá"
        PE = "PE", "Perú"
        PR = "PR", "Puerto Rico"
        PY = "PY", "Paraguay"
        SV = "SV", "El Salvador"
        UK = "UK", "Reino Unido"
        US = "US", "Estados Unidos"
        UY = "UY", "Uruguay"
        VE = "VE", "Venezuela"

    user = models.OneToOneField(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="profile"
    )
    bio = models.TextField(blank=True)
    avatar = models.ImageField(upload_to="avatars/", blank=True, null=True)
    birth_date = models.DateField(null=True, blank=True)
    birth_date_locked = models.BooleanField(default=False)
    gender_identity = models.CharField(
        max_length=20,
        choices=GenderIdentity.choices,
        null=True,
        blank=True,
    )
    birth_date_visible = models.BooleanField(default=True)
    gender_identity_visible = models.BooleanField(default=True)
    is_public = models.BooleanField(default=True)
    visibility = models.CharField(
        max_length=10,
        choices=Visibility.choices,
        default=Visibility.PUBLIC,
    )
    friend_requests_restricted = models.BooleanField(default=False)
    streaming_country = models.CharField(
        max_length=2,
        choices=StreamingCountry.choices,
        default=StreamingCountry.CO,
    )
    feed_tour_status = models.CharField(
        max_length=11,
        choices=OnboardingStatus.choices,
        default=OnboardingStatus.PENDING,
    )
    feed_tour_version = models.PositiveIntegerField(default=1)
    feed_tour_current_step = models.PositiveIntegerField(null=True, blank=True)
    profile_feed_tour_status = models.CharField(
        max_length=11,
        choices=OnboardingStatus.choices,
        default=OnboardingStatus.PENDING,
    )
    profile_feed_tour_version = models.PositiveIntegerField(default=1)
    profile_feed_tour_current_step = models.PositiveIntegerField(null=True, blank=True)
    detail_movie_tour_status = models.CharField(
        max_length=11,
        choices=OnboardingStatus.choices,
        default=OnboardingStatus.PENDING,
    )
    detail_movie_tour_version = models.PositiveIntegerField(default=1)
    detail_movie_tour_current_step = models.PositiveIntegerField(null=True, blank=True)
    terms_accepted_at = models.DateTimeField(null=True, blank=True)
    terms_version = models.CharField(max_length=50, blank=True, default="")

    @property
    def requires_minor_privacy(self):
        return requires_minor_privacy(self.birth_date)

    def save(self, *, force_insert=False, force_update=False, using=None, update_fields=None):
        if update_fields is not None:
            update_fields = set(update_fields)
            if not update_fields:
                return
        using = using or router.db_for_write(type(self), instance=self)
        with transaction.atomic(using=using):
            birth_date = self._meta.get_field("birth_date").to_python(self.birth_date)
            if self.pk is not None:
                # Check the persisted lock and age before a concurrent or partial save.
                previous = type(self).objects.using(using).select_for_update().filter(pk=self.pk).values(
                    "birth_date", "birth_date_locked",
                ).first()
                if previous:
                    if update_fields is not None and "birth_date" not in update_fields:
                        birth_date = previous["birth_date"]
                    writes_lock = update_fields is None or "birth_date_locked" in update_fields
                    if previous["birth_date_locked"] and (
                        birth_date != previous["birth_date"] or (writes_lock and not self.birth_date_locked)
                    ):
                        raise ValidationError({"birth_date": "Birth date is locked and cannot be modified."})

            if requires_minor_privacy(birth_date):
                for field, value in self.MINOR_PRIVACY.items():
                    setattr(self, field, value)
                if update_fields is not None:
                    update_fields.update(self.MINOR_PRIVACY)
            super().save(
                force_insert=force_insert, force_update=force_update, using=using, update_fields=update_fields,
            )

    def __str__(self):
        return f"Profile({self.user.username})"


class PendingUserRegistration(models.Model):
    username = models.CharField(max_length=150)
    email = models.EmailField()
    first_name = models.CharField(max_length=150)
    last_name = models.CharField(max_length=150)
    birth_date = models.DateField()
    password = models.CharField(max_length=128)
    token = models.CharField(max_length=64, unique=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    expires_at = models.DateTimeField(db_index=True)
    confirmed_at = models.DateTimeField(null=True, blank=True)
    terms_accepted_at = models.DateTimeField(null=True, blank=True)
    terms_version = models.CharField(max_length=50, blank=True, default="")

    class Meta:
        indexes = [
            models.Index(fields=["username", "expires_at"], name="core_pendin_usernam_7af75a_idx"),
            models.Index(fields=["email", "expires_at"], name="core_pendin_email_002753_idx"),
        ]
        ordering = ["-created_at", "-id"]

    @property
    def is_confirmed(self):
        return self.confirmed_at is not None

    def is_expired(self):
        return self.expires_at <= timezone.now()

    def save(self, *args, **kwargs):
        if not self.token:
            self.token = secrets.token_urlsafe(32)
        if not self.expires_at:
            self.expires_at = timezone.now() + EMAIL_CONFIRMATION_TTL
        super().save(*args, **kwargs)

    def __str__(self):
        return f"PendingUserRegistration({self.username}, {self.email})"


class PendingEmailChange(models.Model):
    user = models.OneToOneField(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="pending_email_change",
    )
    new_email = models.EmailField()
    token_hash = models.CharField(max_length=64, unique=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    expires_at = models.DateTimeField(db_index=True)
    confirmed_at = models.DateTimeField(null=True, blank=True)
    invalidated_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        indexes = [models.Index(fields=["new_email", "expires_at"], name="core_pendin_new_ema_1210a5_idx")]

    @staticmethod
    def hash_token(token):
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    @classmethod
    def new_token(cls):
        return secrets.token_urlsafe(32)

    @property
    def is_active(self):
        return (
            self.confirmed_at is None
            and self.invalidated_at is None
            and self.expires_at > timezone.now()
        )

    def save(self, *args, **kwargs):
        self.new_email = normalize_email_address(self.new_email)
        if not self.expires_at:
            self.expires_at = timezone.now() + EMAIL_CONFIRMATION_TTL
        super().save(*args, **kwargs)

    def __str__(self):
        return f"PendingEmailChange(user_id={self.user_id})"


class PendingAccountDeletion(models.Model):
    """One-use, hashed credential for the public account-deletion flow."""

    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        related_name="pending_account_deletions",
        null=True,
        blank=True,
    )
    token_hash = models.CharField(max_length=64, unique=True, db_index=True)
    requested_at = models.DateTimeField(auto_now_add=True)
    expires_at = models.DateTimeField(db_index=True)
    used_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-requested_at", "-id"]

    @staticmethod
    def hash_token(token):
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    @classmethod
    def new_token(cls):
        return secrets.token_urlsafe(32)

    @property
    def is_active(self):
        return self.user_id is not None and self.used_at is None and self.expires_at > timezone.now()

    def __str__(self):
        return f"PendingAccountDeletion(id={self.pk}, user_id={self.user_id})"


class UserVisibilityBlock(models.Model):
    owner = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="visibility_blocks",
    )
    blocked_user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="blocked_by_visibility_users",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["owner", "blocked_user"],
                name="unique_user_visibility_block",
            ),
            models.CheckConstraint(
                condition=~models.Q(owner=models.F("blocked_user")),
                name="user_visibility_block_cannot_block_self",
            ),
        ]
        ordering = ["-created_at", "-id"]

    def clean(self):
        if self.owner_id and self.blocked_user_id and self.owner_id == self.blocked_user_id:
            raise ValidationError({"blocked_user": "You cannot block yourself."})

    def save(self, *args, **kwargs):
        self.full_clean()
        return super().save(*args, **kwargs)



class CommentQuerySet(models.QuerySet):

    def visible(self):
        """Exclude moderated public comments without affecting directed messages."""
        return self.exclude(
            visibility=Comment.VISIBILITY_PUBLIC,
            is_hidden=True,
        )

    def with_reaction_stats(self, user):
        qs = self.annotate(
            likes_count=Count("reactions", filter=Q(reactions__reaction_type=CommentReaction.REACT_LIKE), distinct=True),
            dislikes_count=Count("reactions", filter=Q(reactions__reaction_type=CommentReaction.REACT_DISLIKE), distinct=True),
        )

        if not user or not user.is_authenticated:
            return qs.annotate(my_reaction=Value(None, output_field=CharField()))

        return qs.annotate(
            my_reaction=Subquery(
                CommentReaction.objects.filter(
                    comment_id=OuterRef("pk"),
                    user_id=user.id,
                ).values("reaction_type")[:1]
            )
        )



class Comment(models.Model):
    VISIBILITY_PUBLIC = "public"
    VISIBILITY_MENTIONED = "mentioned"
    VISIBILITY_CHOICES = [
        (VISIBILITY_PUBLIC, "Public"),
        (VISIBILITY_MENTIONED, "Mentioned user only"),
    ]

    author = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="comments")
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="comments")
    target_user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        related_name="targeted_comments",
        null=True,
        blank=True,
    )
    body = models.TextField()
    visibility = models.CharField(
        max_length=20,
        choices=VISIBILITY_CHOICES,
        default=VISIBILITY_PUBLIC,
    )
    individual_dispatch = models.BooleanField(default=False)
    is_read = models.BooleanField(default=False)
    is_hidden = models.BooleanField(default=False)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    objects = CommentQuerySet.as_manager()
    mention_pattern = re.compile(r"(?<!\w)@(?P<username>[\w.@+-]+)")

    class Meta:
        ordering = ["-created_at"]

    def clean(self):
        super().clean()
        if self.visibility == self.VISIBILITY_MENTIONED and not self.target_user_id and not (self.pk and self.recipient_states.exists()):
            raise ValidationError({"target_user": "Target user is required for mentioned comments."})

    def save(self, *args, **kwargs):
        if not self.visibility:
            self.visibility = self.VISIBILITY_PUBLIC
        return super().save(*args, **kwargs)

    def __str__(self):
        return f"Comment({self.author_id} -> {self.movie_id})"

    def has_valid_target_mention(self):
        """
        Valida la relación estructurada de un comentario dirigido.

        ``target_user`` es la fuente de verdad del destinatario. El cuerpo puede
        conservar una mención ``@username`` por compatibilidad con clientes
        antiguos, pero los clientes que envían ``mentioned_username`` no deben
        tener que duplicarla en el texto visible.
        """
        if self.visibility != self.VISIBILITY_MENTIONED:
            return False
        return bool(self.body and any(user.pk != self.author_id for user in self.directed_recipients()))

    def delivery_recipients(self):
        """All physical recipients; independent of the conversation projection."""
        if not hasattr(self, "_directed_recipients_cache"):
            recipients = [row.user for row in self.recipient_states.all()]
            self._directed_recipients_cache = recipients or ([self.target_user] if self.target_user_id else [])
        return self._directed_recipients_cache

    def directed_recipients(self):
        if getattr(self, "_individual_conversation", False):
            return [self.target_user]
        return self.delivery_recipients()

    def conversation_contexts(self, viewer):
        """Project a dispatch into authorized pairs without creating Comment rows."""
        if not self.individual_dispatch or getattr(self, "_individual_conversation", False):
            return [self]
        contexts = []
        viewer_id = getattr(viewer, "pk", None)
        for recipient in self.delivery_recipients():
            if viewer_id not in {self.author_id, recipient.pk}:
                continue
            projected = copy(self)
            projected._state = copy(self._state)
            projected._state.fields_cache = self._state.fields_cache.copy()
            projected.target_user = recipient
            projected._individual_conversation = True
            contexts.append(projected)
        return contexts

    def conversation_key_for(self, viewer, counterpart=None):
        contexts = self.conversation_contexts(viewer)
        if self.individual_dispatch and len(contexts) > 1 and counterpart is not None:
            contexts = [comment for comment in contexts if comment.target_user_id == counterpart.pk]
        return contexts[0].conversation_key if len(contexts) == 1 else None

    def directed_participants(self):
        return sorted({user.pk: user for user in [self.author, *self.directed_recipients()]}.values(), key=lambda user: user.pk)

    @property
    def conversation_key(self):
        if self.individual_dispatch and not getattr(self, "_individual_conversation", False):
            return None  # A dispatch has several pair keys, never a shared group key.
        ids = "-".join(str(user.pk) for user in self.directed_participants())
        return f"movie:{self.movie_id}:participants:{ids}"

    def is_read_by(self, user):
        if getattr(user, "pk", None) == self.author_id:
            return self.is_read
        state = next((row for row in self.recipient_states.all() if row.user_id == getattr(user, "pk", None)), None)
        return state.is_read if state else self.is_read


class DirectedCommentRecipient(models.Model):
    comment = models.ForeignKey(Comment, on_delete=models.CASCADE, related_name="recipient_states")
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="directed_comment_receipts")
    is_read = models.BooleanField(default=False)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["comment", "user"], name="unique_directed_comment_recipient")]
        indexes = [models.Index(fields=["user", "is_read"], name="directed_recipient_unread_idx")]


class VideoCommentQuerySet(models.QuerySet):
    def visible(self):
        return self.filter(is_hidden=False)

    def with_reaction_stats(self, user):
        queryset = self.annotate(
            likes_count=Count(
                "reactions",
                filter=Q(reactions__reaction_type="like"),
                distinct=True,
            ),
            dislikes_count=Count(
                "reactions",
                filter=Q(reactions__reaction_type="dislike"),
                distinct=True,
            ),
        )
        if not user or not user.is_authenticated:
            return queryset.annotate(my_reaction=Value(None, output_field=CharField()))
        return queryset.annotate(
            my_reaction=Subquery(
                VideoCommentReaction.objects.filter(
                    video_comment_id=OuterRef("pk"),
                    user_id=user.id,
                ).values("reaction_type")[:1]
            )
        )


class VideoComment(models.Model):
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="video_comments")
    movie = models.ForeignKey("Movie", on_delete=models.CASCADE, related_name="video_comments")
    video = models.FileField(upload_to=video_comment_upload_to, storage=video_comment_storage)
    duration_seconds = models.FloatField()
    mime_type = models.CharField(max_length=100)
    file_size = models.PositiveBigIntegerField()
    is_hidden = models.BooleanField(default=False)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    objects = VideoCommentQuerySet.as_manager()

    class Meta:
        ordering = ["-created_at", "-id"]
        indexes = [
            models.Index(fields=["movie", "-created_at", "-id"], name="video_comment_movie_order_idx"),
            models.Index(fields=["user", "-created_at"], name="video_comment_user_order_idx"),
        ]

    def delete(self, *args, **kwargs):
        storage = self.video.storage if self.video else None
        name = self.video.name if self.video else None
        result = super().delete(*args, **kwargs)
        if storage and name and storage.exists(name):
            storage.delete(name)
        return result

    def __str__(self):
        return f"VideoComment({self.user_id} -> {self.movie_id})"


class ContentReport(models.Model):
    class ContentType(models.TextChoices):
        COMMENT = "comment", "Comment"
        VIDEO_COMMENT = "video_comment", "Video comment"
        USER = "user", "User"

    class Reason(models.TextChoices):
        INAPPROPRIATE_CONTENT = "inappropriate_content", "Inappropriate content"
        HARASSMENT_OR_THREATS = "harassment_or_threats", "Harassment or threats"
        SEXUAL_CONTENT = "sexual_content", "Sexual content"
        SPAM_OR_SCAM = "spam_or_scam", "Spam or scam"
        HATE_OR_DISCRIMINATION = "hate_or_discrimination", "Hate or discrimination"
        OTHER = "other", "Other"

    class Status(models.TextChoices):
        PENDING = "pending", "Pending"
        UNDER_REVIEW = "under_review", "Under review"
        RESOLVED = "resolved", "Resolved"
        REJECTED = "rejected", "Rejected"

    reporter = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="submitted_reports")
    reported_user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="received_reports", null=True, blank=True)
    content_type = models.CharField(max_length=20, choices=ContentType.choices)
    object_id = models.PositiveBigIntegerField(null=True, blank=True)
    reason = models.CharField(max_length=30, choices=Reason.choices)
    details = models.TextField(blank=True)
    status = models.CharField(max_length=20, choices=Status.choices, default=Status.PENDING)
    created_at = models.DateTimeField(auto_now_add=True)
    reviewed_at = models.DateTimeField(null=True, blank=True)
    reviewed_by = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.SET_NULL, related_name="reviewed_content_reports", null=True, blank=True)
    admin_notes = models.TextField(blank=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        indexes = [models.Index(fields=["content_type", "object_id", "status"], name="core_report_target_status_idx")]

    def __str__(self):
        return f"ContentReport({self.pk}, {self.content_type}, {self.status})"


class VideoCommentReaction(models.Model):
    REACT_LIKE = "like"
    REACT_DISLIKE = "dislike"
    REACTION_CHOICES = [
        (REACT_LIKE, "Like"),
        (REACT_DISLIKE, "Dislike"),
    ]

    video_comment = models.ForeignKey(
        VideoComment,
        on_delete=models.CASCADE,
        related_name="reactions",
    )
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="video_comment_reactions",
    )
    reaction_type = models.CharField(max_length=10, choices=REACTION_CHOICES)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["video_comment", "user"],
                name="unique_video_comment_reaction_per_user",
            )
        ]

    def __str__(self):
        return (
            f"VideoCommentReaction(video_comment={self.video_comment_id}, "
            f"user={self.user_id}, reaction={self.reaction_type})"
        )


class CommentReaction(models.Model):
    REACT_LIKE = "like"
    REACT_DISLIKE = "dislike"
    REACTION_CHOICES = [
        (REACT_LIKE, "Like"),
        (REACT_DISLIKE, "Dislike"),
    ]

    comment = models.ForeignKey("Comment", on_delete=models.CASCADE, related_name="reactions")
    user = models.ForeignKey(settings.AUTH_USER_MODEL, on_delete=models.CASCADE, related_name="comment_reactions")
    reaction_type = models.CharField(max_length=10, choices=REACTION_CHOICES)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["comment", "user"], name="unique_comment_reaction_per_user")
        ]

    def __str__(self):
        return f"CommentReaction(comment={self.comment_id}, user={self.user_id}, reaction={self.reaction_type})"


class UserNotification(models.Model):
    TYPE_PRIVATE_MESSAGE = "private_message"
    TYPE_PUBLIC_COMMENT_REACTION = "public_comment_reaction"
    TYPE_PRIVATE_COMMENT_REACTION = "private_comment_reaction"
    TYPE_FRIEND_REQUEST_RECEIVED = "friend_request_received"
    TYPE_VIDEO_COMMENT_REACTION = "video_comment_reaction"
    TYPE_CHOICES = [
        (TYPE_PRIVATE_MESSAGE, "Private message"),
        (TYPE_PUBLIC_COMMENT_REACTION, "Public comment reaction"),
        (TYPE_PRIVATE_COMMENT_REACTION, "Private comment reaction"),
        (TYPE_FRIEND_REQUEST_RECEIVED, "Friend request received"),
        (TYPE_VIDEO_COMMENT_REACTION, "Video comment reaction"),
    ]

    TARGET_ACTIVITY = "activity"
    TARGET_PRIVATE_INBOX = "private_inbox"
    TARGET_TAB_CHOICES = [
        (TARGET_ACTIVITY, "Activity"),
        (TARGET_PRIVATE_INBOX, "Private inbox"),
    ]

    recipient = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="notifications_received",
    )
    actor = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="notifications_triggered",
        null=True,
        blank=True,
    )
    comment = models.ForeignKey(
        "Comment",
        on_delete=models.CASCADE,
        related_name="notifications",
        null=True,
        blank=True,
    )
    video_comment = models.ForeignKey(
        "VideoComment",
        on_delete=models.CASCADE,
        related_name="notifications",
        null=True,
        blank=True,
    )
    movie = models.ForeignKey(
        "Movie",
        on_delete=models.CASCADE,
        related_name="notifications",
        null=True,
        blank=True,
    )
    type = models.CharField(max_length=40, choices=TYPE_CHOICES)
    target_tab = models.CharField(max_length=20, choices=TARGET_TAB_CHOICES)
    reaction_type = models.CharField(
        max_length=10,
        choices=CommentReaction.REACTION_CHOICES,
        null=True,
        blank=True,
    )
    is_read = models.BooleanField(default=False)
    read_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["-created_at", "-id"]
        constraints = [
            models.UniqueConstraint(
                fields=["recipient", "actor", "comment", "type"],
                name="unique_user_notification_per_actor_comment_type",
            ),
            models.UniqueConstraint(
                fields=["recipient", "actor", "video_comment", "type"],
                condition=models.Q(video_comment__isnull=False),
                name="unique_user_notification_per_actor_video_type",
            ),
        ]

    def __str__(self):
        return f"UserNotification({self.type} -> {self.recipient_id})"


class AppBranding(models.Model):
    app_name = models.CharField(max_length=120, default="MiAppSocialMovies")
    default_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    login_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    signup_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    feed_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    movie_detail_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    profile_feed_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    visited_profile_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    personal_data_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    privacy_security_logo = models.ImageField(upload_to="branding/", blank=True, null=True)
    poster_placeholder = models.ImageField(
        upload_to="branding/poster_placeholders/",
        blank=True,
        null=True,
        verbose_name="Imagen para poster no disponible",
    )
    updated_at = models.DateTimeField(auto_now=True)
    is_active = models.BooleanField(default=True)

    class Meta:
        verbose_name = "App Branding"
        verbose_name_plural = "App Branding"
        constraints = [
            models.UniqueConstraint(
                fields=["is_active"],
                condition=models.Q(is_active=True),
                name="unique_active_app_branding",
            ),
        ]
        ordering = ["-is_active", "-updated_at", "-id"]

    def __str__(self):
        status = "active" if self.is_active else "inactive"
        return f"AppBranding({self.app_name} - {status})"

    def clean(self):
        super().clean()
        if self.pk is None and AppBranding.objects.exists():
            raise ValidationError("Only one App Branding configuration is allowed.")

    def save(self, *args, **kwargs):
        self.full_clean()
        result = super().save(*args, **kwargs)
        cache.delete("app_branding_active_v1")
        return result


class ContactCategory(models.TextChoices):
    TECHNICAL = "technical", "Servicio técnico"
    COMMERCIAL = "commercial", "Comercial"
    REQUESTS_SUGGESTIONS = "requests_suggestions", "Peticiones y sugerencias"


class ContactRecipient(models.Model):
    category = models.CharField(max_length=30, choices=ContactCategory.choices, unique=True)
    email = models.EmailField()
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["category"]

    def __str__(self):
        return f"{self.get_category_display()}: {self.email}"


class ContactMessage(models.Model):
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.PROTECT,
        related_name="contact_messages",
    )
    category = models.CharField(max_length=30, choices=ContactCategory.choices)
    subject = models.CharField(max_length=50)
    message = models.CharField(max_length=1500)
    recipient_email = models.EmailField()
    email_sent = models.BooleanField(default=False)
    email_error = models.TextField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at", "-id"]

    def __str__(self):
        return f"ContactMessage({self.pk}: {self.subject})"

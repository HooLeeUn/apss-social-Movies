import re
import logging
import random
from datetime import datetime, time
from time import perf_counter
from django.contrib.auth import get_user_model
from django.contrib.auth.password_validation import validate_password
from django.contrib.auth.validators import UnicodeUsernameValidator
from django.conf import settings
from django.core.cache import cache
from django.core import signing
from django.core.mail import send_mail
from django.db import connection, transaction
from django.db.models import Prefetch, Case, Count, Avg, Exists, F, FloatField, Func, IntegerField, OuterRef, Q, Subquery, Value, When
from django.db.models.functions import Cast, Coalesce, NullIf
from django.contrib.postgres.search import SearchQuery, SearchRank
from rest_framework.generics import RetrieveAPIView, ListAPIView
from rest_framework import generics, permissions, status
from rest_framework.parsers import MultiPartParser, FormParser, JSONParser
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework.utils.urls import remove_query_param, replace_query_param
from rest_framework.exceptions import NotAuthenticated, PermissionDenied, ValidationError
from rest_framework.permissions import IsAuthenticated, AllowAny
from rest_framework.authentication import TokenAuthentication
from rest_framework.authtoken.models import Token
from rest_framework.throttling import SimpleRateThrottle
from .serializers import (
    AppBrandingSerializer,
    FriendMentionSerializer, FriendshipSerializer, UserProfileSerializer, MeSerializer, UserMiniSerializer, UserMiniWithFollowersCountSerializer,
    PostListSerializer, PostCreateSerializer, PostDetailSerializer, SocialActivitySerializer,
    PostWriteSerializer, CommentReactionSerializer, CommentSerializer, MeMessageSerializer, PublicCommentFeedSerializer, RegisterSerializer, MovieListSerializer, MovieAutocompleteSerializer, MovieSearchLightSerializer, MovieSearchResultSerializer,
    cleanup_expired_pending_registrations, username_is_available,
    MyMovieListItemSerializer,
    MyMovieRecommendationItemSerializer,
    UserMovieRecommendationItemSerializer,
    MovieRatingSerializer, ProfileFavoriteSlotSerializer, ProfileFavoriteSlotWriteSerializer,
    ProfileFavoriteMovieSerializer, UserTasteProfileInspectSerializer, WeeklyRecommendationItemSerializer,
    PrivacySettingsSerializer, UserVisibilityBlockSerializer, CreateUserVisibilityBlockSerializer, UserSearchSerializer,
    SocialListUserSerializer, PersonalDataSerializer, DirectedConversationSerializer, DirectedConversationMessageSerializer,
    FriendRequestUserSummarySerializer,
    MovieWatchProvidersSerializer,
    MovieCreditsSerializer, TMDbPersonBriefSerializer, VideoCommentSerializer, FollowingVideoReactionSerializer, VideoCommentUploadSerializer, VideoCommentReactionSerializer,
    OnboardingUpdateSerializer,
    ContactMessageCreateSerializer,
    ContentReportCreateSerializer,
)
from .recommendation_history import set_recommendation
from .models import (
    calculate_age_from_birth_date,
    AppBranding,
    Comment,
    CommentReaction,
    DirectedCommentRecipient,
    Follow,
    Friendship,
    Movie,
    MovieListItem,
    MovieRecommendationItem,
    PendingUserRegistration,
    normalize_email_address,
    normalize_movie_search_text,
    MovieRating,
    ProfileFavoriteMovie,
    Profile,
    Post,
    Rating,
    UserTasteProfile,
    UserDirectorPreference,
    UserGenrePreference,
    UserTypePreference,
    UserNotification,
    UserVisibilityBlock,
    WeeklyRecommendationItem,
    WeeklyRecommendationSnapshot,
    VideoComment,
    VideoCommentReaction,
    ContactCategory,
    ContactMessage,
)
from .permissions import IsAuthorOrReadOnly, IsCommentAuthorOrReadOnly
from .video_comments import validate_video_upload
from .video_playback import playable_video_comments
from .tmdb import TMDbServiceError
from .tmdb_credits import build_local_credits_payload, build_minimal_person_payload, get_movie_credits_payload, get_person_payload
from .trailers import get_movie_trailer_payload
from .watch_providers import get_movie_watch_providers, normalize_country_code, build_empty_watch_provider_payload
from .pagination import AutocompletePagination, DefaultPagination, FeedMoviesPagination
from .social_feed import SocialActivityFeedService
from .profile_activity_shadow import run_profile_activity_shadow
from .weekly_recommendations import (
    get_previous_closed_week_window,
    refresh_weekly_recommendation_snapshot,
)
from .feed_pool import DailyFeedPoolService
from .visibility import (
    annotate_restricted_current_user_for_users,
    can_view_user_profile,
    filter_out_authors_who_blocked_viewer,
    filter_out_users_with_any_restriction,
    filter_out_users_who_restricted_viewer,
    has_restricted_viewer,
    restricted_user_ids,
    restricted_profile_response,
    users_have_any_restriction,
)
from .email_changes import (
    EmailChangeInvalid,
    EmailChangeUnavailable,
    confirm_email_change,
    create_email_change,
    send_email_change_confirmation,
)
from django.core.exceptions import ValidationError as DjangoValidationError
from django.shortcuts import get_object_or_404, redirect
from django.utils import timezone
from .account_deletion import (
    AccountDeletionTokenInvalid,
    confirm_account_deletion,
    create_account_deletion_request,
    delete_user_account,
    send_account_deletion_confirmation,
)


class EmailChangeRateThrottle(SimpleRateThrottle):
    scope = "email_change"
    rate = "10/hour"

    def get_cache_key(self, request, view):
        if not request.user.is_authenticated:
            return None
        return self.cache_format % {"scope": self.scope, "ident": request.user.pk}


class AccountDeletionRateThrottle(SimpleRateThrottle):
    scope = "account_deletion"
    rate = "5/hour"

    def get_cache_key(self, request, view):
        return self.get_ident(request) and self.cache_format % {
            "scope": self.scope,
            "ident": self.get_ident(request),
        }


class AccountDeletionConfirmRateThrottle(AccountDeletionRateThrottle):
    scope = "account_deletion_confirm"
    rate = "20/hour"


class DeleteAccountView(APIView):
    authentication_classes = [TokenAuthentication]
    permission_classes = [IsAuthenticated]

    def post(self, request):
        password = request.data.get("password")
        if not isinstance(password, str) or not request.user.check_password(password):
            return Response({"password": ["The current password is incorrect."]}, status=status.HTTP_400_BAD_REQUEST)
        delete_user_account(request.user)
        return Response({"detail": "Account deleted successfully."}, status=status.HTTP_200_OK)


class ChangePasswordView(APIView):
    authentication_classes = [TokenAuthentication]
    permission_classes = [IsAuthenticated]

    def post(self, request):
        current_password = request.data.get("current_password")
        new_password = request.data.get("new_password")
        confirmation = request.data.get("new_password_confirmation")
        if not isinstance(current_password, str) or not request.user.check_password(current_password):
            return Response({"current_password": ["The current password is incorrect."]}, status=status.HTTP_400_BAD_REQUEST)
        if new_password != confirmation:
            return Response({"new_password_confirmation": ["The passwords do not match."]}, status=status.HTTP_400_BAD_REQUEST)
        if not isinstance(new_password, str):
            return Response({"new_password": ["This field is required."]}, status=status.HTTP_400_BAD_REQUEST)
        try:
            validate_password(new_password, user=request.user)
        except DjangoValidationError as exc:
            return Response({"new_password": list(exc.messages)}, status=status.HTTP_400_BAD_REQUEST)
        request.user.set_password(new_password)
        request.user.save(update_fields=["password"])
        Token.objects.filter(user=request.user).delete()
        return Response(
            {"detail": "Password changed successfully. Please sign in again.", "reauthentication_required": True},
            status=status.HTTP_200_OK,
        )


class AccountDeletionRequestView(APIView):
    permission_classes = [AllowAny]
    authentication_classes = []
    throttle_classes = [AccountDeletionRateThrottle]
    generic_response = {"detail": "If an account exists for this email, we have sent deletion instructions."}

    def post(self, request):
        email = normalize_email_address(request.data.get("email"))
        user = User.objects.filter(email__iexact=email, is_active=True).order_by("pk").first() if email else None
        if user:
            try:
                pending, token = create_account_deletion_request(user)
                send_account_deletion_confirmation(pending=pending, token=token)
            except Exception:
                if "pending" in locals():
                    pending.delete()
                logging.getLogger(__name__).exception("Account deletion confirmation delivery failed")
        return Response(self.generic_response, status=status.HTTP_200_OK)


class AccountDeletionConfirmView(APIView):
    permission_classes = [AllowAny]
    authentication_classes = []
    throttle_classes = [AccountDeletionConfirmRateThrottle]

    def post(self, request, token):
        try:
            confirm_account_deletion(token)
        except AccountDeletionTokenInvalid:
            return Response({"detail": "This account deletion link is invalid or expired."}, status=status.HTTP_400_BAD_REQUEST)
        return Response({"detail": "Account deleted successfully."}, status=status.HTTP_200_OK)


class ContactMessageRateThrottle(SimpleRateThrottle):
    scope = "contact_message"
    rate = "5/hour"

    def get_cache_key(self, request, view):
        if not request.user.is_authenticated:
            return None
        return self.cache_format % {"scope": self.scope, "ident": request.user.pk}


class ContactView(APIView):
    permission_classes = [IsAuthenticated]
    throttle_classes = [ContactMessageRateThrottle]

    category_email_labels = {
        ContactCategory.TECHNICAL: "Technical Support",
        ContactCategory.COMMERCIAL: "Commercial",
        ContactCategory.REQUESTS_SUGGESTIONS: "Requests and Suggestions",
    }
    category_recipient_settings = {
        ContactCategory.TECHNICAL: "CONTACT_EMAIL_SUPPORT",
        ContactCategory.COMMERCIAL: "CONTACT_EMAIL_COMMERCIAL",
        ContactCategory.REQUESTS_SUGGESTIONS: "CONTACT_EMAIL_SUGGESTIONS",
    }

    def post(self, request):
        serializer = ContactMessageCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data

        recipient_setting = self.category_recipient_settings[data["category"]]
        recipient_email = getattr(settings, recipient_setting, "").strip()

        contact_message = ContactMessage.objects.create(
            user=request.user,
            category=data["category"],
            subject=data["subject"],
            message=data["message"],
            recipient_email=recipient_email,
        )
        if not recipient_email:
            error = f"Contact recipient setting {recipient_setting} is not configured."
            logger.error(
                "%s category=%s message_id=%s",
                error,
                data["category"],
                contact_message.pk,
            )
            contact_message.email_error = error
            contact_message.save(update_fields=["email_error"])
            return Response(
                {"detail": "No recipient email is configured for this category."},
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )

        category_label = self.category_email_labels[data["category"]]
        email_subject = f"[RecCool][{category_label}] {contact_message.subject}"
        email_body = (
            "RecCool Contact Message\n\n"
            f"Usuario:\n{request.user.get_username()}\n\n"
            f"Email del usuario:\n{request.user.email or 'No disponible'}\n\n"
            f"Categoría:\n{contact_message.get_category_display()} ({contact_message.category})\n\n"
            f"Asunto:\n{contact_message.subject}\n\n"
            f"Mensaje:\n{contact_message.message}\n\n"
            f"Fecha:\n{contact_message.created_at.isoformat()}\n\n"
            f"ContactMessage ID:\n{contact_message.pk}"
        )

        try:
            sent_count = send_mail(
                subject=email_subject,
                message=email_body,
                from_email=settings.DEFAULT_FROM_EMAIL,
                recipient_list=[recipient_email],
                fail_silently=False,
            )
            if sent_count != 1:
                raise RuntimeError("Email backend did not confirm delivery.")
        except Exception as exc:
            logger.exception("Contact email delivery failed for message_id=%s", contact_message.pk)
            contact_message.email_error = str(exc)[:2000]
            contact_message.save(update_fields=["email_error"])
            return Response(
                {"detail": "The message was saved, but the email could not be sent."},
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )

        contact_message.email_sent = True
        contact_message.email_error = None
        contact_message.save(update_fields=["email_sent", "email_error"])
        return Response(
            {"detail": "Message sent successfully."},
            status=status.HTTP_201_CREATED,
        )


User = get_user_model()
logger = logging.getLogger(__name__)
BRANDING_CACHE_KEY = "app_branding_active_v1"

LEGAL_POLICIES_PAYLOAD = {
    "title": "Políticas y Términos",
    "last_updated": "2026-10-16",
    "sections": [
        {
            "subtitle": "Información general de QNext",
            "content": [
                "QNext es una plataforma social de películas y series.",
                "Permite descubrir, calificar, comentar, recomendar, guardar películas, seguir usuarios y crear amistades.",
                "Las recomendaciones pueden personalizarse a partir de calificaciones, preferencias, interacciones y actividad social del usuario.",
                "QNext es una plataforma independiente.",
            ],
        },
        {
            "subtitle": "Sistema de calificaciones de RecCool",
            "content": [
                "Las calificaciones externas se usan como referencia inicial mientras RecCool construye su propia base de calificaciones.",
                "Mientras una película o serie tenga menos de 100 calificaciones propias en RecCool, la calificación general combina la calificación de referencia de TMDB con el promedio de las calificaciones realizadas por los usuarios de RecCool. El peso de las calificaciones propias aumenta progresivamente a medida que se reciben nuevas valoraciones.",
                "Al alcanzar 100 calificaciones propias en una película o serie, la calificación general utiliza exclusivamente el promedio de las calificaciones realizadas por los usuarios de RecCool.",
                "Las calificaciones y el número de votos provenientes de TMDB corresponden a información de referencia obtenida al momento de su incorporación o actualización en RecCool y no necesariamente se sincronizan en tiempo real. Por esta razón, pueden diferir de los valores mostrados posteriormente por TMDB.",
                "Las calificaciones del usuario pueden ser visibles según su configuración de privacidad, seguidores y amigos.",
                "RecCool puede utilizar calificaciones, preferencias e interacciones de sus usuarios para rankings, recomendaciones, personalización y otras funcionalidades internas de la plataforma.",
            ],
        },
        {
            "subtitle": "Privacidad básica de perfiles",
            "content": [
                "Al crear cuenta, el usuario reconoce que su perfil se crea inicialmente como público.",
                "Los datos personales visibles y la actividad pública pueden mostrarse según la configuración activa del usuario.",
                "El usuario puede cambiar su perfil a privado desde “Privacidad y Seguridad”.",
                "La visibilidad de calificaciones, comentarios, recomendaciones, seguidores, amigos y datos personales depende de la configuración del perfil y permisos definidos por el usuario.",
            ],
        },
        {
            "subtitle": "Conducta y contenido",
            "content": [
                "Los usuarios son responsables de sus comentarios, calificaciones, recomendaciones, mensajes y demás contenido publicado.",
                "No se permite contenido ofensivo, ilegal, discriminatorio, amenazante, fraudulento, difamatorio, que vulnere derechos de terceros o exponga información privada de otras personas.",
                "QNext podrá moderar, limitar, ocultar, suspender o eliminar contenido o cuentas que incumplan estas políticas o afecten la seguridad de la comunidad.",
            ],
        },
        {
            "subtitle": "Exactitud de datos externos",
            "content": [
                "RecCool no garantiza la exactitud absoluta, disponibilidad permanente o actualización inmediata de información proveniente de TMDB u otras fuentes externas.",
                "Los títulos, sinopsis, posters, directores, casting, géneros, años, votos, calificaciones externas y demás información obtenida de fuentes externas pueden contener errores, cambios o diferencias respecto a la información disponible posteriormente en dichas fuentes.",
                "RecCool podrá corregir, actualizar u ocultar información cuando sea necesario.",
            ],
        },
        {
            "subtitle": "Eliminación de contenido y cuentas",
            "content": [
                "QNext podrá retirar contenido que infrinja derechos de terceros, privacidad, seguridad, propiedad intelectual o normas de convivencia.",
                "El usuario podrá solicitar eliminación o modificación de información personal cuando sea legalmente procedente.",
                "Algunas interacciones pueden conservarse de forma agregada, anonimizada o seudonimizada para seguridad, auditoría, estadísticas o funcionamiento técnico.",
            ],
        },
    ],
    "data_protection_sections": [
        {
            "subtitle": "Tratamiento de Datos Personales",
            "content": [
                "En Colombia, QNext aplica la Ley 1581 de 2012 como marco de protección de datos personales.",
                "Resumen del Artículo 8 de la Ley 1581 de 2012: el titular puede conocer, actualizar y rectificar sus datos, solicitar prueba de autorización, ser informado del uso de sus datos, presentar quejas y revocar autorización o solicitar supresión cuando proceda.",
                "Resumen del Artículo 9 de la Ley 1581 de 2012: el tratamiento requiere autorización previa, expresa e informada del titular, salvo excepciones legales.",
                "Resumen de los Artículos 17 y 18 de la Ley 1581 de 2012: responsable y encargado deben proteger la seguridad y confidencialidad, conservar adecuadamente la información y atender consultas y reclamos.",
                "En Estados Unidos, QNext observará la normativa aplicable cuando corresponda, incluyendo CCPA/CPRA para residentes de California si aplica.",
                "Derechos generales: conocer, actualizar, rectificar, solicitar eliminación, limitar tratamiento y consultar uso de datos cuando sea legalmente procedente.",
                "Finalidades del tratamiento: autenticación, funcionamiento de la plataforma, personalización de recomendaciones, interacción social, seguridad, prevención de abuso, soporte, análisis, mejora del servicio y comunicaciones de cuenta.",
                "QNext podrá utilizar información agregada, anonimizada o seudonimizada con fines estadísticos, analíticos, académicos, de mejora del servicio, entrenamiento de sistemas de recomendación y optimización de experiencia de usuario, sin identificar individualmente a los usuarios ni comprometer información personal sensible.",
                "QNext está dirigido únicamente a usuarios mayores de 13 años.",
            ],
        }
    ],
    "intellectual_property_sections": [
        {
            "subtitle": "Propiedad Intelectual de QNext",
            "content": [
                "QNext conserva derechos sobre marca, nombre, logotipo, identidad visual, diseño de interfaz, experiencia de usuario, estructura de navegación, textos propios, componentes visuales, organización de información, lógica de presentación, rankings, sistemas de recomendación, combinaciones, curaduría, compilaciones de datos, código fuente, arquitectura técnica y funcionalidades propias.",
                "Se prohíbe copiar, reproducir, distribuir, modificar, extraer masivamente, hacer scraping, ingeniería inversa, plagiar, clonar diseño, reutilizar elementos distintivos o usar comercialmente elementos de QNext sin autorización.",
                "Los datos, imágenes y demás contenidos provenientes de fuentes externas pertenecen a sus respectivos titulares y se utilizan de acuerdo con las condiciones aplicables a dichas fuentes.",
                "El contenido generado por usuarios pertenece o queda bajo responsabilidad del usuario que lo publica; al publicarlo, concede a QNext licencia no exclusiva para mostrarlo, almacenarlo, procesarlo y distribuirlo dentro de la plataforma.",
                "QNext podrá retirar contenido que infrinja propiedad intelectual, privacidad, seguridad, convivencia o derechos de terceros.",
                "QNext no autoriza el uso de su marca ni elementos visuales para crear productos confundibles o competidores.",
            ],
        }
    ],
    "credits": {
        "subtitle": "Créditos y fuentes externas",
        "content": [
            "This product uses the TMDB API but is not endorsed or certified by TMDB.",
            "RecCool utiliza información obtenida a través de TMDB para complementar el catálogo de películas y series, incluyendo, según disponibilidad, títulos, años, tipos de producción, géneros, directores, casting, sinopsis, posters, calificaciones promedio, número de votos y otra información asociada a las producciones.",
            "La información externa puede corresponder a datos obtenidos en distintos momentos y no necesariamente se encuentra sincronizada en tiempo real con TMDB.",
            "TMDB y sus elementos de marca pertenecen a sus respectivos titulares. La utilización de información de TMDB por parte de RecCool no implica patrocinio, aprobación ni certificación por parte de TMDB.",
            "La información sobre disponibilidad de películas y series en servicios de streaming, alquiler o compra puede provenir de los datos de proveedores disponibles a través de TMDB, cuya información de disponibilidad es proporcionada por JustWatch. JustWatch es una marca de su respectivo titular.",
        ],
        "tmdb": {
            "description": "TMDB complementa el catálogo de películas y series y sus datos de referencia.",
            "attribution": "This product uses the TMDB API but is not endorsed or certified by TMDB.",
            "rights_notice": "TMDB conserva sus derechos sobre sus bases de datos, marcas, activos y contenidos.",
        },
        "independence_notice": "La utilización de información de TMDB por parte de RecCool no implica patrocinio, aprobación ni certificación por parte de TMDB.",
    },
}


class LegalPoliciesView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        return Response(LEGAL_POLICIES_PAYLOAD, status=status.HTTP_200_OK)


def is_restricted_by_visited_user(visited_user, authenticated_user):
    return has_restricted_viewer(visited_user, authenticated_user)


def get_user_follow_target(username):
    return User.objects.filter(username=username).select_related("profile").first()


def validate_follow_allowed(request_user, target):
    if target == request_user:
        return "You cannot follow yourself.", status.HTTP_400_BAD_REQUEST
    if is_restricted_by_visited_user(target, request_user):
        return "You cannot follow this user.", status.HTTP_403_FORBIDDEN
    profile = target.profile if hasattr(target, "profile") else None
    if profile and profile.visibility == Profile.Visibility.PRIVATE:
        return "You cannot follow a private profile.", status.HTTP_403_FORBIDDEN
    return None, None


def validate_friend_request_allowed(request_user, target):
    if target == request_user:
        return "You cannot send a friendship request to yourself.", status.HTTP_400_BAD_REQUEST
    if is_restricted_by_visited_user(target, request_user):
        return "You cannot send a friendship request to this user.", status.HTTP_403_FORBIDDEN
    if request_user.profile.friend_requests_restricted:
        return "You are not allowed to send friendship requests.", status.HTTP_403_FORBIDDEN
    if target.profile.friend_requests_restricted:
        return "This user is not accepting friendship requests.", status.HTTP_403_FORBIDDEN
    return None, None


def split_search_terms(search):
    return [term for term in re.split(r"\s+", search.strip()) if term]


MOVIE_SEARCH_FIELD_WEIGHTS = (
    ("title_spanish", 60),
    ("title_english", 55),
    ("director", 30),
    ("cast_members", 15),
    ("genre", 12),
    ("type", 8),
)
MOVIE_SEARCH_SYNOPSIS_WEIGHT = ("synopsis", 2)
MOVIE_SEARCH_YEAR_WEIGHT = 6
MOVIE_SEARCH_SHORT_TERM_LENGTH = 2
MOVIE_SEARCH_RELEVANCE_GROUPS = (
    (("title_spanish", "title_english"), 500),
    (("director",), 250),
    (("cast_members",), 120),
    (("genre", "type"), 60),
)

MOVIE_AUTOCOMPLETE_SEARCH_FIELD_MAP = {
    "title_spanish": "title_spanish_search",
    "title_english": "title_english_search",
    "director": "director_search",
    "cast_members": "cast_members_search",
}
MOVIE_AUTOCOMPLETE_SEARCH_FIELDS = frozenset(MOVIE_AUTOCOMPLETE_SEARCH_FIELD_MAP)
MOVIE_AUTOCOMPLETE_FAST_FIELDS = (
    "title_spanish",
    "title_english",
    "director",
)
MOVIE_AUTOCOMPLETE_EXTENDED_FIELDS = (
    "cast_members",
)
MOVIE_AUTOCOMPLETE_EXTENDED_MATCH_FIELDS = (
    *MOVIE_AUTOCOMPLETE_FAST_FIELDS,
    *MOVIE_AUTOCOMPLETE_EXTENDED_FIELDS,
)
MOVIE_AUTOCOMPLETE_MIN_TERM_LENGTH = 3
MOVIE_AUTOCOMPLETE_SEARCH_LOOKUP_SUFFIX = "__contains"


def _build_movie_term_match(term, weighted_fields, search_lookup_suffix):
    """Return an OR predicate for one search term across searchable metadata."""
    term_match = Q()
    for field, _weight in weighted_fields:
        term_match |= Q(**{f"{field}{search_lookup_suffix}": term})

    if term.isdigit():
        term_match |= Q(release_year=int(term))

    return term_match


def _build_movie_terms_group_match(terms, fields, search_lookup_suffix):
    """Return an AND predicate requiring every term to match one field in a group."""
    group_match = Q()
    for term in terms:
        term_match = Q()
        for field in fields:
            term_match |= Q(**{f"{field}{search_lookup_suffix}": term})
        group_match &= term_match
    return group_match


def _map_movie_search_field(field, search_field_map):
    if not search_field_map:
        return field
    return search_field_map.get(field, field)


def _map_movie_weighted_fields(weighted_fields, search_field_map, allowed_fields=None):
    return [
        (_map_movie_search_field(field, search_field_map), weight)
        for field, weight in weighted_fields
        if allowed_fields is None or field in allowed_fields
    ]


def _map_movie_relevance_groups(search_field_map, allowed_fields=None):
    mapped_groups = []
    for fields, weight in MOVIE_SEARCH_RELEVANCE_GROUPS:
        mapped_fields = tuple(
            _map_movie_search_field(field, search_field_map)
            for field in fields
            if allowed_fields is None or field in allowed_fields
        )
        if mapped_fields:
            mapped_groups.append((mapped_fields, weight))
    return mapped_groups


def apply_movie_search(
    queryset,
    search,
    include_relevance=True,
    include_synopsis=True,
    use_unaccent=None,
    search_field_map=None,
    normalize_terms=False,
    allowed_fields=None,
    search_lookup_suffix=None,
):
    if normalize_terms:
        search = normalize_movie_search_text(search)

    terms = split_search_terms(search)
    if not terms:
        return queryset

    weighted_fields = list(MOVIE_SEARCH_FIELD_WEIGHTS)
    if include_synopsis:
        weighted_fields.append(MOVIE_SEARCH_SYNOPSIS_WEIGHT)
    weighted_fields = _map_movie_weighted_fields(weighted_fields, search_field_map, allowed_fields)
    relevance_groups = _map_movie_relevance_groups(search_field_map, allowed_fields)

    if search_lookup_suffix is None:
        if use_unaccent is None:
            use_unaccent = connection.vendor == "postgresql"
        search_lookup_suffix = "__unaccent__icontains" if use_unaccent else "__icontains"

    # Main functional rule: every typed term must match at least one metadata
    # field. Inside a single term we use OR across metadata fields; across terms
    # we combine with AND so common words or years cannot make unrelated movies
    # pass the filter by themselves.
    filters = Q()
    for term in terms:
        filters &= _build_movie_term_match(term, weighted_fields, search_lookup_suffix)

    filtered_queryset = queryset.filter(filters)
    if not include_relevance:
        return filtered_queryset

    score_expr = Value(0, output_field=IntegerField())
    relevance_terms = [
        term
        for term in terms
        if term.isdigit() or len(term) > MOVIE_SEARCH_SHORT_TERM_LENGTH
    ]
    if not relevance_terms:
        relevance_terms = terms

    text_relevance_terms = [term for term in relevance_terms if not term.isdigit()]
    for fields, weight in relevance_groups:
        if not text_relevance_terms:
            break
        group_match = _build_movie_terms_group_match(
            text_relevance_terms,
            fields,
            search_lookup_suffix,
        )
        score_expr += Case(
            When(group_match, then=Value(weight)),
            default=Value(0),
            output_field=IntegerField(),
        )

    for term in relevance_terms:
        for field, weight in weighted_fields:
            lookup = {f"{field}{search_lookup_suffix}": term}
            score_expr += Case(
                When(**lookup, then=Value(weight)),
                default=Value(0),
                output_field=IntegerField(),
            )

        if term.isdigit():
            year_lookup = {"release_year": int(term)}
            score_expr += Case(
                When(**year_lookup, then=Value(MOVIE_SEARCH_YEAR_WEIGHT)),
                default=Value(0),
                output_field=IntegerField(),
            )

    return filtered_queryset.annotate(search_relevance=score_expr)


def _is_autocomplete_year_term(term):
    return term.isdigit() and len(term) == 4 and int(term) >= 1000


def _get_autocomplete_terms(search):
    normalized_search = normalize_movie_search_text(search)
    terms = split_search_terms(normalized_search)
    return [
        term
        for term in terms
        if term.isdigit() or len(term) >= MOVIE_AUTOCOMPLETE_MIN_TERM_LENGTH
    ]


def _split_autocomplete_search_terms(search):
    terms = _get_autocomplete_terms(search)
    year_terms = []
    text_terms = []
    for term in terms:
        if _is_autocomplete_year_term(term):
            year = int(term)
            if year not in year_terms:
                year_terms.append(year)
        else:
            text_terms.append(term)
    return text_terms, year_terms


def _apply_autocomplete_year_filters(queryset, year_terms):
    for year in year_terms:
        queryset = queryset.filter(release_year=year)
    return queryset


def _annotate_recency_score(queryset):
    current_year = timezone.now().year
    return queryset.annotate(
        recency_score=Case(
            When(release_year__isnull=True, then=Value(4)),
            When(release_year__gte=current_year - 9, then=Value(0)),
            When(release_year__gte=current_year - 19, then=Value(1)),
            When(release_year__gte=current_year - 29, then=Value(2)),
            default=Value(3),
            output_field=IntegerField(),
        )
    )


def _get_autocomplete_recency_ordering(queryset, year_terms):
    if year_terms:
        return queryset, []
    return _annotate_recency_score(queryset), ["recency_score"]


def _map_autocomplete_fields(fields):
    return tuple(MOVIE_AUTOCOMPLETE_SEARCH_FIELD_MAP[field] for field in fields)


def _build_autocomplete_terms_filter(terms, fields, include_release_year=False):
    filters = Q()
    for term in terms:
        term_match = Q()
        for field in fields:
            term_match |= Q(**{f"{field}{MOVIE_AUTOCOMPLETE_SEARCH_LOOKUP_SUFFIX}": term})
        if include_release_year and term.isdigit():
            term_match |= Q(release_year=int(term))
        filters &= term_match
    return filters


def _build_autocomplete_group_match(terms, fields):
    text_terms = [term for term in terms if not term.isdigit()]
    if not text_terms:
        return Q(pk__isnull=False)
    return _build_autocomplete_terms_filter(text_terms, fields)


def _build_title_boost_annotations(normalized_query):
    """Build local-column title ranking signals shared by movie searches."""
    if not normalized_query:
        no_match = Q(pk__isnull=True)
        return {
            name: Case(
                When(no_match, then=Value(1)),
                default=Value(0),
                output_field=IntegerField(),
            )
            for name in (
                "exact_title_match",
                "complete_word_title_match",
                "prefix_title_match",
            )
        }

    exact_title_filter = Q(title_english_search=normalized_query) | Q(
        title_spanish_search=normalized_query
    )
    complete_word_title_filter = (
        Q(title_english_search=normalized_query)
        | Q(title_english_search__startswith=f"{normalized_query} ")
        | Q(title_english_search__endswith=f" {normalized_query}")
        | Q(title_english_search__contains=f" {normalized_query} ")
        | Q(title_spanish_search=normalized_query)
        | Q(title_spanish_search__startswith=f"{normalized_query} ")
        | Q(title_spanish_search__endswith=f" {normalized_query}")
        | Q(title_spanish_search__contains=f" {normalized_query} ")
    )
    prefix_title_filter = Q(title_english_search__startswith=normalized_query) | Q(
        title_spanish_search__startswith=normalized_query
    )
    return {
        "exact_title_match": Case(
            When(exact_title_filter, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
        "complete_word_title_match": Case(
            When(complete_word_title_filter, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
        "prefix_title_match": Case(
            When(prefix_title_filter, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
    }


def _autocomplete_relevance_ordering():
    return (
        "-exact_title_match",
        "-complete_word_title_match",
        "-prefix_title_match",
        "-autocomplete_title_match",
        "-autocomplete_director_match",
        F("external_rating").desc(nulls_last=True),
        "-external_votes",
        F("release_year").desc(nulls_last=True),
        "-id",
    )


def _order_autocomplete_fast_queryset(queryset, terms, year_terms=None):
    title_fields = _map_autocomplete_fields(("title_spanish", "title_english"))
    director_fields = _map_autocomplete_fields(("director",))
    title_match = _build_autocomplete_group_match(terms, title_fields)
    director_match = _build_autocomplete_group_match(terms, director_fields)
    normalized_query = " ".join(terms)

    return queryset.annotate(
        **_build_title_boost_annotations(normalized_query),
        autocomplete_title_match=Case(
            When(title_match, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
        autocomplete_director_match=Case(
            When(director_match, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
    ).order_by(*_autocomplete_relevance_ordering())


def build_movie_autocomplete_fast_queryset(queryset, search):
    # Fast lane: query only pre-normalized title/director columns plus direct
    # release_year filters. Four-digit year terms are removed from the textual
    # predicate so PostgreSQL can use the release_year index instead of checking
    # every autocomplete text column with LIKE.
    text_terms, year_terms = _split_autocomplete_search_terms(search)
    if not text_terms and not year_terms:
        return queryset.none()

    fast_fields = _map_autocomplete_fields(MOVIE_AUTOCOMPLETE_FAST_FIELDS)
    filters = _build_autocomplete_terms_filter(text_terms, fast_fields)
    queryset = _apply_autocomplete_year_filters(queryset, year_terms)
    return _order_autocomplete_fast_queryset(queryset.filter(filters), text_terms, year_terms)


def build_movie_autocomplete_extended_queryset(queryset, search, fast_queryset=None):
    # Extended lane: appended only after the title/director fast lane cannot fill
    # the requested page. Each text term may match any autocomplete metadata that
    # is allowed for the endpoint, so cross-field queries like title + cast still
    # keep AND semantics across all terms. Genre/type are intentionally excluded
    # from autocomplete text predicates, and four-digit years stay as release_year
    # filters instead of text LIKE predicates.
    text_terms, year_terms = _split_autocomplete_search_terms(search)
    if not text_terms and not year_terms:
        return queryset.none()

    match_fields = _map_autocomplete_fields(MOVIE_AUTOCOMPLETE_EXTENDED_MATCH_FIELDS)
    filters = _build_autocomplete_terms_filter(text_terms, match_fields)
    extended_queryset = _apply_autocomplete_year_filters(queryset, year_terms).filter(filters)
    if fast_queryset is not None:
        extended_queryset = extended_queryset.exclude(pk__in=fast_queryset.values("pk"))
    title_fields = _map_autocomplete_fields(("title_spanish", "title_english"))
    director_fields = _map_autocomplete_fields(("director",))
    return extended_queryset.annotate(
        **_build_title_boost_annotations(" ".join(text_terms)),
        autocomplete_title_match=Case(
            When(_build_autocomplete_group_match(text_terms, title_fields), then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
        autocomplete_director_match=Case(
            When(_build_autocomplete_group_match(text_terms, director_fields), then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        ),
    ).order_by(*_autocomplete_relevance_ordering())


def apply_movie_autocomplete_search(queryset, search):
    # Legacy queryset helper: keep the old broad autocomplete predicate for
    # callers that inspect or reuse it directly, but drop the expensive
    # search_relevance annotation. The API endpoint below uses the explicit
    # two-phase fast/extended lane builders instead.
    return apply_movie_search(
        queryset,
        search,
        include_relevance=False,
        include_synopsis=False,
        use_unaccent=False,
        search_field_map=MOVIE_AUTOCOMPLETE_SEARCH_FIELD_MAP,
        search_lookup_suffix=MOVIE_AUTOCOMPLETE_SEARCH_LOOKUP_SUFFIX,
        normalize_terms=True,
        allowed_fields=MOVIE_AUTOCOMPLETE_SEARCH_FIELDS,
    )


VALID_FEED_GENRES = {
    "Action",
    "Animation",
    "Comedy",
    "Documentary",
    "Drama",
    "Horror",
    "Musical",
    "Sci-Fi",
}

FEED_GENRE_ALIASES = {
    "sci fi": "Sci-Fi",
    "science fiction": "Sci-Fi",
    "ciencia ficcion": "Sci-Fi",
    "ciencia ficción": "Sci-Fi",
}


def normalize_feed_genre_candidate(value):
    candidate = re.sub(r"\s+", " ", value.strip())
    if not candidate:
        return None
    lowered = candidate.lower()
    if lowered in FEED_GENRE_ALIASES:
        return FEED_GENRE_ALIASES[lowered]
    return next((genre for genre in VALID_FEED_GENRES if genre.lower() == lowered), None)


def parse_feed_genre_filters(request):
    raw_values = []
    for key in ("genres", "genre"):
        values = request.query_params.getlist(key)
        for value in values:
            if value:
                raw_values.extend(value.split(","))

    normalized = []
    seen = set()
    for item in raw_values:
        matched_genre = normalize_feed_genre_candidate(item)
        if matched_genre is None or matched_genre in seen:
            continue
        seen.add(matched_genre)
        normalized.append(matched_genre)
    return normalized[:3]


def apply_feed_genre_filters(queryset, genres):
    if not genres:
        return queryset

    for genre in genres:
        normalized_genre = re.escape(genre.lower())
        genre_lookup = rf"(^|,\s*){normalized_genre}(\s*,|$)"
        queryset = queryset.filter(
            Q(genre_key=genre)
            | Q(genre_key__startswith=f"{genre}|")
            | Q(genre_key__endswith=f"|{genre}")
            | Q(genre_key__contains=f"|{genre}|")
            | Q(genre__iregex=genre_lookup)
        )
    return queryset


def annotate_comments_for_user(queryset, user):
    return queryset.with_reaction_stats(user).prefetch_related(
        Prefetch("recipient_states", queryset=DirectedCommentRecipient.objects.select_related("user", "user__profile")),
    )


def can_access_directed_comment_reactions(user, comment):
    if comment.visibility != Comment.VISIBILITY_MENTIONED:
        return True
    if not user or not user.is_authenticated:
        return False
    return user.id in {participant.pk for participant in comment.directed_participants()}


def is_valid_directed_comment(comment):
    if comment.visibility != Comment.VISIBILITY_MENTIONED:
        return False
    return comment.has_valid_target_mention()


def filter_valid_directed_comments(queryset):
    valid_ids = [comment.id for comment in queryset.prefetch_related("recipient_states__user") if is_valid_directed_comment(comment)]
    if not valid_ids:
        return queryset.none()
    return queryset.filter(id__in=valid_ids).order_by("-created_at", "-id")


def get_valid_directed_comment_ids(queryset):
    optimized_queryset = queryset.prefetch_related("recipient_states__user").select_related(
        "author",
        "author__profile",
        "movie",
        "target_user",
        "target_user__profile",
    ).only(
        "id",
        "author",
        "author__username",
        "author__profile",
        "visibility",
        "body",
        "movie",
        "target_user_id",
        "target_user",
        "target_user__username",
        "target_user__profile",
    )
    return [comment.id for comment in optimized_queryset if is_valid_directed_comment(comment)]


def directed_recipient_q(user, unread=False):
    receipts = DirectedCommentRecipient.objects.filter(user=user)
    if unread:
        receipts = receipts.filter(is_read=False)
    legacy = Q(target_user=user) & ~Q(pk__in=DirectedCommentRecipient.objects.values("comment_id"))
    if unread:
        legacy &= Q(is_read=False)
    return Q(pk__in=receipts.values("comment_id")) | legacy


def directed_recipient_filter(user, unread=False):
    return {"pk__in": Comment.objects.filter(directed_recipient_q(user, unread)).values("pk")}


def mark_directed_read(user, ids):
    ids = list(ids)
    with transaction.atomic():
        updated = DirectedCommentRecipient.objects.filter(comment_id__in=ids, user=user, is_read=False).update(is_read=True)
        legacy = Comment.objects.filter(pk__in=ids, target_user=user, recipient_states__isnull=True, is_read=False)
        updated += legacy.update(is_read=True)
        Comment.objects.filter(pk__in=ids, target_user=user).update(is_read=True)
        UserNotification.objects.filter(comment_id__in=ids, recipient=user, type=UserNotification.TYPE_PRIVATE_MESSAGE).update(is_read=True, read_at=timezone.now())
    return updated


def get_unread_private_message_count(user):
    queryset = (
        Comment.objects.filter(
            visibility=Comment.VISIBILITY_MENTIONED,
            **directed_recipient_filter(user, unread=True),
        )
        .exclude(author=user)
        .select_related("target_user")
        .order_by("-created_at", "-id")
    )
    valid_ids = get_valid_directed_comment_ids(queryset)
    if not valid_ids:
        return 0
    return len(valid_ids)


def build_actor_payload(actor, request):
    if not actor:
        return None
    avatar = None
    if hasattr(actor, "profile") and actor.profile.avatar:
        avatar_url = actor.profile.avatar.url
        avatar = request.build_absolute_uri(avatar_url) if request else avatar_url
    full_name = f"{(actor.first_name or '').strip()} {(actor.last_name or '').strip()}".strip()
    return {
        "id": actor.id,
        "username": actor.username,
        "display_name": full_name or actor.username,
        "avatar": avatar,
    }


def build_notification_message(notification):
    actor_username = notification.actor.username if notification.actor else "Alguien"
    if notification.type == UserNotification.TYPE_FRIEND_REQUEST_RECEIVED:
        return f"Tienes una solicitud de amistad de @{actor_username}"
    if notification.type == UserNotification.TYPE_PUBLIC_COMMENT_REACTION:
        if notification.reaction_type == CommentReaction.REACT_DISLIKE:
            return f"A {actor_username} no le gustó tu comentario público"
        return f"A {actor_username} le gustó tu comentario público"
    if notification.type == UserNotification.TYPE_PRIVATE_COMMENT_REACTION:
        if notification.reaction_type == CommentReaction.REACT_DISLIKE:
            return f"A {actor_username} no le gustó tu mensaje"
        return f"A {actor_username} le gustó tu mensaje"
    if notification.type == UserNotification.TYPE_VIDEO_COMMENT_REACTION:
        if notification.reaction_type == VideoCommentReaction.REACT_DISLIKE:
            return f"A {actor_username} no le gustó tu video"
        return f"A {actor_username} le gustó tu video"
    return "Tienes una notificación"




def get_received_pending_friend_requests_queryset(user):
    return (
        Friendship.objects
        .filter(status=Friendship.STATUS_PENDING)
        .filter(Q(user1=user) | Q(user2=user))
        .exclude(requester=user)
        .select_related("user1", "user2", "user1__profile", "user2__profile", "requester", "requester__profile")
        .order_by("-updated_at", "-created_at", "-id")
    )


def get_friend_request_notification_state(recipient, friendship):
    return (
        UserNotification.objects
        .filter(
            recipient=recipient,
            actor=friendship.requester,
            type=UserNotification.TYPE_FRIEND_REQUEST_RECEIVED,
            comment__isnull=True,
            movie__isnull=True,
        )
        .order_by("-updated_at", "-id")
        .first()
    )


def is_friend_request_notification_read(recipient, friendship):
    notification = get_friend_request_notification_state(recipient, friendship)
    if not notification or not notification.is_read:
        return False
    if not notification.read_at:
        return True
    return notification.read_at >= friendship.updated_at


def mark_friend_request_notifications_read(user, friendship_ids=None):
    friendships = get_received_pending_friend_requests_queryset(user)
    if friendship_ids is not None:
        friendships = friendships.filter(id__in=friendship_ids)

    updated = 0
    now = timezone.now()
    for friendship in friendships:
        existing = get_friend_request_notification_state(user, friendship)
        was_unread = not (
            existing
            and existing.is_read
            and (not existing.read_at or existing.read_at >= friendship.updated_at)
        )
        if existing:
            UserNotification.objects.filter(pk=existing.pk).update(
                is_read=True,
                read_at=now,
                target_tab=UserNotification.TARGET_ACTIVITY,
            )
        else:
            UserNotification.objects.create(
                recipient=user,
                actor=friendship.requester,
                type=UserNotification.TYPE_FRIEND_REQUEST_RECEIVED,
                target_tab=UserNotification.TARGET_ACTIVITY,
                is_read=True,
                read_at=now,
            )
        if was_unread:
            updated += 1
    return updated

def get_current_reaction_notifications_queryset(user):
    base_queryset = UserNotification.objects.filter(recipient=user).exclude(
        comment__visibility=Comment.VISIBILITY_PUBLIC,
        comment__is_hidden=True,
    ).exclude(
        Q(type=UserNotification.TYPE_VIDEO_COMMENT_REACTION)
        & ~Q(video_comment_id__in=playable_video_comments(user).order_by().values("pk"))
    )
    reaction_types = {
        UserNotification.TYPE_PUBLIC_COMMENT_REACTION,
        UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
        UserNotification.TYPE_VIDEO_COMMENT_REACTION,
    }
    result_ids = []
    seen_keys = set()
    for notification in base_queryset.order_by("-updated_at", "-id"):
        if notification.type in reaction_types:
            if not notification.actor_id:
                continue
            if notification.type == UserNotification.TYPE_VIDEO_COMMENT_REACTION:
                if not notification.video_comment_id:
                    continue
                current_reaction_exists = VideoCommentReaction.objects.filter(
                    video_comment_id=notification.video_comment_id,
                    user_id=notification.actor_id,
                    reaction_type=notification.reaction_type,
                ).exists()
                object_id = notification.video_comment_id
            else:
                if not notification.comment_id:
                    continue
                current_reaction_exists = CommentReaction.objects.filter(
                    comment_id=notification.comment_id,
                    user_id=notification.actor_id,
                    reaction_type=notification.reaction_type,
                ).exists()
                object_id = notification.comment_id
            if not current_reaction_exists:
                continue
            key = (
                notification.recipient_id,
                notification.actor_id,
                object_id,
                notification.type,
            )
            if key in seen_keys:
                continue
            seen_keys.add(key)
        result_ids.append(notification.id)

    if not result_ids:
        return UserNotification.objects.none()
    return UserNotification.objects.filter(id__in=result_ids)


def filter_comments_visible_to_user(queryset, user):
    queryset = queryset.exclude(
        visibility=Comment.VISIBILITY_PUBLIC,
        is_hidden=True,
    )
    queryset = filter_out_authors_who_blocked_viewer(queryset, user, author_field="author")
    if not user or not user.is_authenticated:
        return queryset.filter(visibility=Comment.VISIBILITY_PUBLIC)

    return queryset.filter(
        Q(visibility=Comment.VISIBILITY_PUBLIC)
        | Q(author=user)
        | directed_recipient_q(user)
    )


def build_profile_favorite_movie_payload_by_id(viewer_user, movie_ids, perspective_user=None):
    if not movie_ids:
        return {}

    perspective = perspective_user or viewer_user
    movies = (
        Movie.objects.filter(id__in=movie_ids)
        .with_display_rating()
        .with_my_rating(perspective)
        .with_following_rating_stats_for_user_id(getattr(perspective, "id", None))
        .annotate(
            general_rating=F("display_rating"),
            owner_rating=F("my_rating"),
            owner_following_avg_rating=F("following_avg_rating"),
            owner_following_ratings_count=F("following_ratings_count"),
        )
    )
    serialized_movies = ProfileFavoriteMovieSerializer(movies, many=True)
    return {item["id"]: item for item in serialized_movies.data}



class RegisterView(generics.CreateAPIView):
    queryset = User.objects.all()
    serializer_class = RegisterSerializer
    permission_classes = [AllowAny]

    def _build_confirmation_url(self, request, pending_registration):
        backend_base_url = getattr(settings, "BACKEND_BASE_URL", "").rstrip("/")
        path = f"/api/register/confirm-email/{pending_registration.token}/"
        if backend_base_url:
            return f"{backend_base_url}{path}"
        return request.build_absolute_uri(path)

    def _send_confirmation_email(self, request, pending_registration):
        confirmation_url = self._build_confirmation_url(request, pending_registration)
        email_backend = getattr(settings, "EMAIL_BACKEND", "")
        masked_token = (
            f"{pending_registration.token[:8]}…{pending_registration.token[-6:]}"
            if pending_registration.token
            else "—"
        )

        try:
            sent_count = send_mail(
                subject="Confirma tu email en ReCCool",
                message=(
                    "Bienvenido a ReCCool\n\n"
                    "Para terminar tu registro, confirma tu email desde este enlace:\n"
                    f"{confirmation_url}\n\n"
                    "El enlace vence en 24 horas."
                ),
                from_email=getattr(settings, "DEFAULT_FROM_EMAIL", None),
                recipient_list=[pending_registration.email],
                fail_silently=False,
            )
        except Exception:
            logger.exception(
                "Failed to send signup confirmation email for pending_registration_id=%s "
                "email=%s backend=%s token_preview=%s",
                pending_registration.pk,
                pending_registration.email,
                email_backend,
                masked_token,
            )
            raise

        if email_backend == "django.core.mail.backends.console.EmailBackend":
            logger.info(
                "Signup confirmation email rendered to console backend for "
                "pending_registration_id=%s email=%s token_preview=%s. "
                "Open the Django runserver terminal to copy the confirmation link.",
                pending_registration.pk,
                pending_registration.email,
                masked_token,
            )
        else:
            logger.info(
                "Signup confirmation email send requested for pending_registration_id=%s "
                "email=%s backend=%s sent_count=%s token_preview=%s",
                pending_registration.pk,
                pending_registration.email,
                email_backend,
                sent_count,
                masked_token,
            )

    def create(self, request, *args, **kwargs):
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        pending_registration = serializer.save()
        self._send_confirmation_email(request, pending_registration)

        return Response(
            {
                "detail": "Registro pendiente. Revisa tu correo para confirmar tu email.",
                "email": pending_registration.email,
            },
            status=status.HTTP_201_CREATED,
        )


class RegisterUsernameAvailabilityView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        username = (request.query_params.get("username") or "").strip()
        if not username:
            return Response(
                {"available": False, "detail": "Username is required."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if len(username) < 8:
            return Response(
                {"available": False, "detail": "Username must be at least 8 characters."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        try:
            UnicodeUsernameValidator()(username)
        except DjangoValidationError as exc:
            return Response(
                {"available": False, "detail": exc.messages[0] if exc.messages else "Invalid username."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        return Response({"available": username_is_available(username)})


class RegisterConfirmEmailView(APIView):
    permission_classes = [AllowAny]

    def _frontend_redirect(self, value):
        frontend_base_url = getattr(settings, "FRONTEND_BASE_URL", "http://localhost:3000").rstrip("/")
        return redirect(f"{frontend_base_url}/login?verified={value}")

    def get(self, request, token):
        cleanup_expired_pending_registrations()
        pending_registration = PendingUserRegistration.objects.filter(
            token=token,
            confirmed_at__isnull=True,
        ).first()
        if not pending_registration:
            return self._frontend_redirect("expired")
        if pending_registration.expires_at <= timezone.now():
            pending_registration.delete()
            return self._frontend_redirect("expired")

        birth_date = pending_registration.birth_date
        age = calculate_age_from_birth_date(birth_date)
        if age is None or age < 13:
            pending_registration.delete()
            return self._frontend_redirect("expired")

        with transaction.atomic():
            username_exists = User.objects.filter(
                username__iexact=pending_registration.username
            ).exists()
            email_exists = User.objects.filter(
                email__iexact=pending_registration.email
            ).exists()
            if username_exists or email_exists:
                pending_registration.delete()
                return self._frontend_redirect("expired")

            user = User(
                username=pending_registration.username,
                email=pending_registration.email,
                first_name=pending_registration.first_name,
                last_name=pending_registration.last_name,
                password=pending_registration.password,
            )
            user.save()
            profile, _ = Profile.objects.get_or_create(user=user)
            profile.birth_date = birth_date
            profile.birth_date_locked = True
            profile.terms_accepted_at = pending_registration.terms_accepted_at
            profile.terms_version = pending_registration.terms_version
            profile.save(update_fields=["birth_date", "birth_date_locked", "terms_accepted_at", "terms_version"])
            pending_registration.delete()

        return self._frontend_redirect("1")


class UserSearchView(APIView):
    permission_classes = [IsAuthenticated]
    RESULTS_LIMIT = 20

    def get(self, request):
        query = self._normalize_query(request.query_params.get("q"))
        if not query:
            return Response([], status=status.HTTP_200_OK)

        queryset = (
            User.objects.filter(username__icontains=query, is_staff=False, is_superuser=False)
            .exclude(id=request.user.id)
        )
        queryset = filter_out_users_who_restricted_viewer(queryset, request.user).order_by("username")[: self.RESULTS_LIMIT]
        serializer = UserSearchSerializer(queryset, many=True)
        return Response(serializer.data, status=status.HTTP_200_OK)

    @staticmethod
    def _normalize_query(raw_query):
        query = (raw_query or "").strip()
        query = query.lstrip("@").strip()
        return query


class AppBrandingView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        payload = cache.get(BRANDING_CACHE_KEY)
        if payload is not None:
            return Response(payload, status=status.HTTP_200_OK)

        branding = (
            AppBranding.objects.filter(is_active=True).order_by("-updated_at", "-id").first()
            or AppBranding.objects.order_by("-updated_at", "-id").first()
        )
        if not branding:
            payload = {"app_name": "MiAppSocialMovies", "default_logo_url": None, "poster_placeholder": None}
            cache.set(BRANDING_CACHE_KEY, payload, timeout=300)
            return Response(payload, status=status.HTTP_200_OK)

        payload = AppBrandingSerializer(branding, context={"request": request}).data
        cache.set(BRANDING_CACHE_KEY, payload, timeout=300)
        return Response(payload, status=status.HTTP_200_OK)


class UserProfileView(RetrieveAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = UserProfileSerializer
    lookup_field = "username"
    queryset = (
        User.objects
        .select_related("profile")
        .annotate(
            followers_count=Count("followers", distinct=True),
            following_count=Count("following", distinct=True),
            posts_count=Count("posts", distinct=True),
            avg_post_rating=Avg("posts__ratings__score"),
        )
    )

    def retrieve(self, request, *args, **kwargs):
        obj = self.get_object()
        if has_restricted_viewer(obj, request.user):
            return restricted_profile_response()
        can_view_full_profile = can_view_user_profile(obj, request.user)
        if not request.user.is_authenticated and not can_view_full_profile:
            raise PermissionDenied("You do not have permission to view this profile.")
        serializer = self.get_serializer(
            obj,
            context={
                **self.get_serializer_context(),
                "can_view_full_profile": can_view_full_profile,
            },
        )
        return Response(serializer.data)

class MeView(generics.RetrieveUpdateAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = MeSerializer
    parser_classes = [JSONParser, MultiPartParser, FormParser]  # para avatar

    def get_object(self):
        # Traemos el User autenticado pero anotado con stats (1 query)
        return (
            User.objects
            .select_related("profile")
            .annotate(
                followers_count=Count("followers", distinct=True),
                following_count=Count("following", distinct=True),
                posts_count=Count("posts", distinct=True),
                avg_post_rating=Avg("posts__ratings__score"), 
            )
            .get(pk=self.request.user.pk)
        )

    def get_queryset(self):
        return User.objects.all()


class MeOnboardingView(APIView):
    permission_classes = [permissions.IsAuthenticated]
    tour_names = ("feed", "profile_feed", "detail_movie")
    allowed_transitions = {
        Profile.OnboardingStatus.PENDING: {
            Profile.OnboardingStatus.IN_PROGRESS,
            Profile.OnboardingStatus.SKIPPED,
        },
        Profile.OnboardingStatus.IN_PROGRESS: {
            Profile.OnboardingStatus.IN_PROGRESS,
            Profile.OnboardingStatus.COMPLETED,
            Profile.OnboardingStatus.SKIPPED,
        },
    }

    @classmethod
    def representation(cls, profile):
        return {
            tour: {
                "status": getattr(profile, f"{tour}_tour_status"),
                "version": getattr(profile, f"{tour}_tour_version"),
                "current_step": getattr(profile, f"{tour}_tour_current_step"),
            }
            for tour in cls.tour_names
        }

    def get(self, request):
        profile = Profile.objects.get(user=request.user)
        return Response(self.representation(profile))

    def patch(self, request):
        serializer = OnboardingUpdateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        data = serializer.validated_data
        tour = data["tour"]

        with transaction.atomic():
            profile = Profile.objects.select_for_update().get(user=request.user)
            status_field = f"{tour}_tour_status"
            current_status = getattr(profile, status_field)
            new_status = data["status"]
            if new_status not in self.allowed_transitions.get(current_status, set()):
                raise ValidationError(
                    {"status": f"Cannot transition from {current_status} to {new_status}."}
                )

            version_field = f"{tour}_tour_version"
            step_field = f"{tour}_tour_current_step"
            setattr(profile, status_field, new_status)
            setattr(profile, version_field, data["version"])
            setattr(profile, step_field, data.get("current_step"))
            profile.save(update_fields=[status_field, version_field, step_field])

        return Response(self.representation(profile))


class MePersonalDataView(generics.RetrieveUpdateAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = PersonalDataSerializer
    parser_classes = [JSONParser, MultiPartParser, FormParser]

    def get_throttles(self):
        if self.request.method in {"PUT", "PATCH"} and "email" in self.request.data:
            return [EmailChangeRateThrottle()]
        return []

    def get_object(self):
        return User.objects.select_related("profile").get(pk=self.request.user.pk)

    def update(self, request, *args, **kwargs):
        partial = kwargs.pop("partial", False)
        instance = self.get_object()
        serializer = self.get_serializer(instance, data=request.data, partial=partial)
        serializer.is_valid(raise_exception=True)
        requested_email = serializer.validated_data.get("email")
        self.perform_update(serializer)

        email_change_pending = False
        confirmation_sent = False
        if requested_email is not None and normalize_email_address(requested_email) != normalize_email_address(instance.email):
            try:
                pending, token = create_email_change(user=instance, new_email=requested_email)
            except EmailChangeUnavailable:
                raise ValidationError({"email": "The requested email cannot be used."})
            if pending:
                try:
                    send_email_change_confirmation(request=request, pending=pending, token=token)
                except Exception:
                    return Response(
                        {"detail": "Personal data was saved, but the confirmation email could not be sent. Try again later."},
                        status=status.HTTP_503_SERVICE_UNAVAILABLE,
                    )
                email_change_pending = True
                confirmation_sent = True

        data = dict(serializer.data)
        data["detail"] = (
            "Personal data was saved. The email change is pending confirmation; "
            "the current email remains active until confirmation."
            if email_change_pending
            else "Personal data was saved."
        )
        data["email_change_pending"] = email_change_pending
        data["confirmation_email_sent"] = confirmation_sent
        return Response(data)


class ConfirmEmailChangeView(APIView):
    permission_classes = [AllowAny]

    def get(self, request, token):
        try:
            user = confirm_email_change(token)
        except EmailChangeUnavailable:
            return Response(
                {"detail": "This email change can no longer be completed."},
                status=status.HTTP_409_CONFLICT,
            )
        except EmailChangeInvalid:
            return Response(
                {"detail": "This email change link is invalid or expired."},
                status=status.HTTP_400_BAD_REQUEST,
            )
        return Response(
            {"detail": "Email changed successfully.", "email": user.email},
            status=status.HTTP_200_OK,
        )
    
class FollowToggleView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, username):
        """Seguir a username"""
        target = get_user_follow_target(username)
        if not target:
            return Response({"detail": "User not found."}, status=status.HTTP_404_NOT_FOUND)

        error_detail, error_status = validate_follow_allowed(request.user, target)
        if error_detail:
            return Response({"detail": error_detail}, status=error_status)

        try:
            obj, created = Follow.objects.get_or_create(
                follower=request.user,
                following=target,
            )
        except DjangoValidationError as exc:
            return Response({"detail": exc.message_dict if hasattr(exc, "message_dict") else exc.messages}, status=status.HTTP_400_BAD_REQUEST)

        # counts actualizados
        return Response({
            "following": True,
            "created": created,
            "followers_count": target.followers.count(),
            "following_count": target.following.count(),
        }, status=status.HTTP_201_CREATED if created else status.HTTP_200_OK)

    def delete(self, request, username):
        """Dejar de seguir a username"""
        target = User.objects.filter(username=username).first()
        if not target:
            return Response({"detail": "User not found."}, status=status.HTTP_404_NOT_FOUND)

        deleted, _ = Follow.objects.filter(
            follower=request.user,
            following=target
        ).delete()

        return Response({
            "following": False,
            "deleted": deleted > 0,
            "followers_count": target.followers.count(),
            "following_count": target.following.count(),
        }, status=status.HTTP_200_OK)

class UserFollowersListView(ListAPIView):
    permission_classes = [AllowAny]
    serializer_class = UserMiniSerializer

    def get_queryset(self):
        username = self.kwargs["username"]
        target = get_object_or_404(User.objects.select_related("profile"), username=username)
        if not can_view_user_profile(target, self.request.user):
            raise PermissionDenied("You do not have permission to view this profile.")
        follower_ids = Follow.objects.filter(
            following__username=username
        ).values_list("follower_id", flat=True)

        return (
            User.objects
            .filter(following__following__username=username)  # users que siguen a <username>
            .select_related("profile")
            .order_by("username")
            .distinct()
        )

class UserFollowingListView(ListAPIView):
    permission_classes = [AllowAny]
    serializer_class = UserMiniWithFollowersCountSerializer

    def get_serializer_class(self):
        username = self.kwargs.get("username", "")
        if username.lower() == "me":
            return SocialListUserSerializer
        return UserMiniWithFollowersCountSerializer

    def get_queryset(self):
        username = self.kwargs["username"]
        if username.lower() == "me":
            if not self.request.user.is_authenticated:
                raise NotAuthenticated("Authentication credentials were not provided.")
            target = self.request.user
        else:
            target = get_object_or_404(User.objects.select_related("profile"), username=username)
            if not can_view_user_profile(target, self.request.user):
                raise PermissionDenied("You do not have permission to view this profile.")

        followers_count_subquery = (
            Follow.objects
            .filter(following_id=OuterRef("pk"))
            .values("following_id")
            .annotate(total=Count("id"))
            .values("total")
        )

        following_qs = User.objects.filter(followers__follower=target)  # users que <target> está siguiendo
        if self.request.user.is_authenticated and target.id == self.request.user.id:
            following_qs = filter_out_users_who_restricted_viewer(following_qs, self.request.user)

        return (
            following_qs
            .select_related("profile")
            .annotate(
                followers_count=Coalesce(
                    Subquery(followers_count_subquery, output_field=IntegerField()),
                    Value(0),
                )
            )
            .order_by("username")
            .distinct()
        )


class UserFriendsListView(ListAPIView):
    permission_classes = [AllowAny]
    serializer_class = SocialListUserSerializer

    def get_queryset(self):
        target = get_object_or_404(
            User.objects.select_related("profile"),
            username=self.kwargs["username"],
        )
        if not can_view_user_profile(target, self.request.user):
            raise PermissionDenied("You do not have permission to view this profile.")

        queryset = (
            User.objects
            .filter(
                Q(friendships_as_user1__user2=target, friendships_as_user1__status=Friendship.STATUS_ACCEPTED)
                | Q(friendships_as_user2__user1=target, friendships_as_user2__status=Friendship.STATUS_ACCEPTED)
            )
            .exclude(id=target.id)
            .select_related("profile")
            .annotate(followers_count=Count("followers", distinct=True))
            .order_by("username")
            .distinct()
        )
        if self.request.user.is_authenticated:
            queryset = filter_out_users_who_restricted_viewer(queryset, self.request.user)
        return queryset


class MeFollowingListView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = SocialListUserSerializer

    def get_queryset(self):
        followers_count_subquery = (
            Follow.objects
            .filter(following_id=OuterRef("pk"))
            .values("following_id")
            .annotate(total=Count("id"))
            .values("total")
        )
        return (
            filter_out_users_who_restricted_viewer(
                User.objects
                .filter(followers__follower=self.request.user)
                .exclude(id=self.request.user.id),
                self.request.user,
            )
            .select_related("profile")
            .annotate(
                followers_count=Coalesce(
                    Subquery(followers_count_subquery, output_field=IntegerField()),
                    Value(0),
                )
            )
            .order_by("username")
            .distinct()
        )


class SocialFollowingListView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = SocialListUserSerializer

    def get_queryset(self):
        return (
            filter_out_users_who_restricted_viewer(
                User.objects
                .filter(followers__follower=self.request.user)
                .exclude(id=self.request.user.id),
                self.request.user,
            )
            .select_related("profile")
            .annotate(followers_count=Count("followers", distinct=True))
            .order_by("username")
            .distinct()
        )
        
class FriendshipRequestCreateView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, username):
        target = User.objects.filter(username=username).select_related("profile").first()
        if not target:
            return Response({"detail": "User not found."}, status=status.HTTP_404_NOT_FOUND)

        error_detail, error_status = validate_friend_request_allowed(request.user, target)
        if error_detail:
            return Response({"detail": error_detail}, status=error_status)

        friendship = Friendship.between(request.user, target).first()
        if friendship is None:
            friendship = Friendship.objects.create(
                requester=request.user,
                user1=request.user,
                user2=target,
                status=Friendship.STATUS_PENDING,
            )
            serializer = FriendshipSerializer(friendship, context={"request": request})
            return Response(serializer.data, status=status.HTTP_201_CREATED)

        if friendship.status == Friendship.STATUS_ACCEPTED:
            return Response({"detail": "You are already friends."}, status=status.HTTP_400_BAD_REQUEST)

        if friendship.status == Friendship.STATUS_PENDING:
            serializer = FriendshipSerializer(friendship, context={"request": request})
            return Response(serializer.data, status=status.HTTP_200_OK)

        friendship.requester = request.user
        friendship.status = Friendship.STATUS_PENDING
        friendship.save()
        serializer = FriendshipSerializer(friendship, context={"request": request})
        return Response(serializer.data, status=status.HTTP_200_OK)

    def delete(self, request, username):
        target = User.objects.filter(username=username).first()
        if not target:
            return Response({"detail": "User not found."}, status=status.HTTP_404_NOT_FOUND)

        friendship = Friendship.between(request.user, target).filter(
            status=Friendship.STATUS_PENDING,
            requester=request.user,
        ).first()
        if friendship:
            friendship.status = Friendship.STATUS_CANCELLED
            friendship.save()
            serializer = FriendshipSerializer(friendship, context={"request": request})
            return Response(serializer.data, status=status.HTTP_200_OK)
        return Response({"cancelled": False}, status=status.HTTP_200_OK)


class FriendshipRequestAcceptView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, pk):
        friendship = get_object_or_404(Friendship.objects.select_related("user1", "user2", "requester"), pk=pk)
        if friendship.status != Friendship.STATUS_PENDING:
            return Response({"detail": "Only pending friendship requests can be accepted."}, status=status.HTTP_400_BAD_REQUEST)
        if friendship.requester_id == request.user.id:
            return Response({"detail": "You cannot accept your own friendship request."}, status=status.HTTP_400_BAD_REQUEST)
        if friendship.other_user(friendship.requester).id != request.user.id:
            return Response({"detail": "You cannot accept this friendship request."}, status=status.HTTP_403_FORBIDDEN)
        if friendship.friend_requests_restricted_for_pair():
            return Response({"detail": Friendship.RESTRICTED_FRIENDSHIP_ERROR}, status=status.HTTP_403_FORBIDDEN)

        friendship.status = Friendship.STATUS_ACCEPTED
        friendship.save()
        return Response(FriendshipSerializer(friendship, context={"request": request}).data, status=status.HTTP_200_OK)


class FriendshipRequestRejectView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, pk):
        friendship = get_object_or_404(Friendship.objects.select_related("user1", "user2", "requester"), pk=pk)
        if friendship.status != Friendship.STATUS_PENDING:
            return Response({"detail": "Only pending friendship requests can be rejected."}, status=status.HTTP_400_BAD_REQUEST)
        if friendship.requester_id == request.user.id:
            return Response({"detail": "You cannot reject your own friendship request."}, status=status.HTTP_400_BAD_REQUEST)
        if friendship.other_user(friendship.requester).id != request.user.id:
            return Response({"detail": "You cannot reject this friendship request."}, status=status.HTTP_403_FORBIDDEN)

        friendship.status = Friendship.STATUS_REJECTED
        friendship.save()
        return Response(FriendshipSerializer(friendship, context={"request": request}).data, status=status.HTTP_200_OK)


class FriendshipRequestCancelView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, pk):
        friendship = get_object_or_404(Friendship.objects.select_related("user1", "user2", "requester"), pk=pk)
        if friendship.status != Friendship.STATUS_PENDING:
            return Response({"detail": "Only pending friendship requests can be cancelled."}, status=status.HTTP_400_BAD_REQUEST)
        if friendship.requester_id != request.user.id:
            return Response({"detail": "You can only cancel requests you sent."}, status=status.HTTP_403_FORBIDDEN)

        friendship.status = Friendship.STATUS_CANCELLED
        friendship.save()
        return Response(FriendshipSerializer(friendship, context={"request": request}).data, status=status.HTTP_200_OK)


class FriendshipDeleteView(APIView):
    permission_classes = [IsAuthenticated]

    def delete(self, request, username=None, pk=None):
        if pk is not None:
            friendship = Friendship.objects.filter(
                Q(user1=request.user) | Q(user2=request.user),
                pk=pk,
            ).first()
        else:
            target = User.objects.filter(username=username).first()
            if not target:
                return Response({"detail": "User not found."}, status=status.HTTP_404_NOT_FOUND)
            friendship = Friendship.between(request.user, target).first()

        if not friendship or friendship.status != Friendship.STATUS_ACCEPTED:
            return Response({"detail": "Friendship not found."}, status=status.HTTP_404_NOT_FOUND)

        friendship.requester = request.user
        friendship.status = Friendship.STATUS_CANCELLED
        friendship.save()
        return Response(status=status.HTTP_204_NO_CONTENT)


class FriendsListView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = FriendshipSerializer

    def get_queryset(self):
        hidden_user_ids = restricted_user_ids(self.request.user)
        return (
            Friendship.objects
            .filter(status=Friendship.STATUS_ACCEPTED)
            .filter(Q(user1=self.request.user) | Q(user2=self.request.user))
            .exclude(Q(user1_id__in=hidden_user_ids) | Q(user2_id__in=hidden_user_ids))
            .select_related("user1", "user2", "user1__profile", "user2__profile", "requester")
        )


class FriendMentionListView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = FriendMentionSerializer

    def get_queryset(self):
        friends_queryset = filter_out_users_with_any_restriction(
            User.objects.filter(
                Q(friendships_as_user1__user2=self.request.user, friendships_as_user1__status=Friendship.STATUS_ACCEPTED)
                | Q(friendships_as_user2__user1=self.request.user, friendships_as_user2__status=Friendship.STATUS_ACCEPTED)
            ).filter(is_staff=False, is_superuser=False),
            self.request.user,
        )
        search = self.request.query_params.get("search")
        if search:
            friends_queryset = friends_queryset.filter(username__icontains=search.strip())

        return friends_queryset.select_related("profile").order_by("username").distinct()


class SocialFriendsListView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = SocialListUserSerializer

    def get_queryset(self):
        friends_queryset = (
            filter_out_users_who_restricted_viewer(
                User.objects
                .filter(
                    Q(friendships_as_user1__user2=self.request.user, friendships_as_user1__status=Friendship.STATUS_ACCEPTED)
                    | Q(friendships_as_user2__user1=self.request.user, friendships_as_user2__status=Friendship.STATUS_ACCEPTED)
                )
                .exclude(id=self.request.user.id),
                self.request.user,
            )
            .select_related("profile")
            .annotate(followers_count=Count("followers", distinct=True))
            .order_by("username")
            .distinct()
        )
        return friends_queryset


class ReceivedFriendshipRequestsView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = FriendshipSerializer

    def get_queryset(self):
        return (
            Friendship.objects
            .filter(status=Friendship.STATUS_PENDING)
            .filter(Q(user1=self.request.user) | Q(user2=self.request.user))
            .exclude(requester=self.request.user)
            .select_related("user1", "user2", "user1__profile", "user2__profile", "requester")
        )


class SentFriendshipRequestsView(ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = FriendshipSerializer

    def get_queryset(self):
        return (
            Friendship.objects
            .filter(status=Friendship.STATUS_PENDING, requester=self.request.user)
            .select_related("user1", "user2", "user1__profile", "user2__profile", "requester")
        )


class MeFriendRequestsView(APIView):
    permission_classes = [IsAuthenticated]

    def get(self, request):
        pending = (
            Friendship.objects
            .filter(status=Friendship.STATUS_PENDING)
            .filter(Q(user1=request.user) | Q(user2=request.user))
            .select_related("user1", "user2", "user1__profile", "user2__profile", "requester")
        )
        sent_users = []
        received_users = []
        for friendship in pending:
            other_user = friendship.other_user(request.user)
            other_user.friendship_id = friendship.id
            other_user.followers_count = other_user.followers.count()
            if friendship.requester_id == request.user.id:
                sent_users.append(other_user)
            else:
                received_users.append(other_user)

        context = {"request": request}
        return Response({
            "sent": FriendRequestUserSummarySerializer(sent_users, many=True, context=context).data,
            "received": FriendRequestUserSummarySerializer(received_users, many=True, context=context).data,
        }, status=status.HTTP_200_OK)


class FeedFollowingView(ListAPIView):
    """
    Posts de gente que sigo (según Follow), ordenados por -created_at.
    """
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = PostListSerializer

    def get_queryset(self):
        qs = (
            Post.objects.feed_following(self.request.user)
            .with_rating_stats()
            .with_comment_stats()
            .select_related("author", "author__profile")
            .order_by("-created_at")
        )
        return qs.with_my_rating(self.request.user)

class DiscoverView(ListAPIView):
    """
    Posts globales ordenados por mejor promedio.
    """
    permission_classes = [AllowAny]
    serializer_class = PostListSerializer

    def get_queryset(self):
        qs = (
            Post.objects.feed_discover()
            .select_related("author", "author__profile")
        )
        return qs.with_my_rating(self.request.user)
    
class PostListCreateView(generics.ListCreateAPIView):
    permission_classes = [permissions.IsAuthenticatedOrReadOnly]
    parser_classes = [JSONParser, MultiPartParser, FormParser]

    def get_queryset(self):
        qs = (
            Post.objects.all()
            .with_rating_stats()
            .with_comment_stats()
            .select_related("author", "author__profile")
            .order_by("-created_at")
        )
        return qs.with_my_rating(self.request.user)

    def get_serializer_class(self):
        return PostCreateSerializer if self.request.method == "POST" else PostListSerializer
    def perform_create(self, serializer):
        serializer.save(author=self.request.user)


class PostDetailView(generics.RetrieveUpdateDestroyAPIView):
    permission_classes = [permissions.IsAuthenticatedOrReadOnly, IsAuthorOrReadOnly]
    parser_classes = [JSONParser, MultiPartParser, FormParser]
    serializer_class = PostDetailSerializer

    def get_queryset(self):
        qs = (
            Post.objects.all()
            .with_rating_stats()
            .with_comment_stats()
            .select_related("author", "author__profile")
        )
        return qs.with_my_rating(self.request.user)
    
    def get_serializer_class(self):
        if self.request.method in ["PATCH", "PUT"]:
            return PostWriteSerializer
        return PostDetailSerializer


class PostRatingView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def put(self, request, pk):
        post = get_object_or_404(Post, pk=pk)

        score = request.data.get("score")
        try:
            score = int(score)
        except (TypeError, ValueError):
            return Response({"score": "Debe ser un entero 1..10"}, status=status.HTTP_400_BAD_REQUEST)

        if score not in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10):
            return Response({"score": "Debe estar entre 1 y 10"}, status=status.HTTP_400_BAD_REQUEST)

        rating, created = Rating.objects.update_or_create(
            user=request.user,
            post=post,
            defaults={"score": score},
        )

        return Response(
            {"post": post.id, "my_rating": rating.score, "created": created},
            status=status.HTTP_200_OK,
        )

    def delete(self, request, pk):
        post = get_object_or_404(Post, pk=pk)
        Rating.objects.filter(user=request.user, post=post).delete()
        return Response(status=status.HTTP_204_NO_CONTENT)
    




class PublicCommentsFeedView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = PublicCommentFeedSerializer

    def get_queryset(self):
        user = self.request.user

        if user.is_authenticated:
            is_following = Exists(Follow.objects.filter(
                follower_id=user.id, following_id=OuterRef("author_id"),
            ))
            is_friend = Exists(Friendship.objects.filter(
                status=Friendship.STATUS_ACCEPTED,
            ).filter(
                Q(user1_id=user.id, user2_id=OuterRef("author_id"))
                | Q(user2_id=user.id, user1_id=OuterRef("author_id"))
            ))
        else:
            is_following = Value(False)
            is_friend = Value(False)

        queryset = (
            Comment.objects.visible().filter(
                visibility=Comment.VISIBILITY_PUBLIC,
            )
            .select_related("author", "author__profile", "movie", "target_user")
            .annotate(
                author_followers_count=Count("author__followers", distinct=True),
                is_following_author=is_following,
                is_friend_author=is_friend,
            )
            .annotate(
                feed_category=Case(
                    When(
                        Q(is_following_author=False)
                        & Q(is_friend_author=False)
                        & ~Q(author_id=getattr(user, "id", None)),
                        then=Value(1),
                    ),
                    When(is_following_author=True, then=Value(2)),
                    When(Q(is_friend_author=True) & Q(is_following_author=False), then=Value(3)),
                    default=Value(4),
                    output_field=IntegerField(),
                )
            )
            .order_by("feed_category", "-author_followers_count", "-created_at", "-id")
        )

        queryset = filter_out_authors_who_blocked_viewer(queryset, user, author_field="author")
        return annotate_comments_for_user(queryset, user)


class ProfileFeedActivityView(generics.ListAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = SocialActivitySerializer

    def get_queryset(self):
        scope = SocialActivityFeedService.normalize_scope(
            self.request.query_params.get("scope")
        )

        if not settings.PROFILE_ACTIVITY_SHADOW_ENABLED:
            return SocialActivityFeedService.build_feed(
                user=self.request.user,
                scope=scope,
            )
        started = perf_counter()
        legacy = SocialActivityFeedService.build_feed(user=self.request.user, scope=scope)
        self._profile_activity_shadow_context = (scope, legacy, perf_counter() - started)
        return legacy

    def paginate_queryset(self, queryset):
        page = super().paginate_queryset(queryset)
        context = getattr(self, "_profile_activity_shadow_context", None)
        if context is not None and page is not None:
            scope, legacy, legacy_duration = context
            # Use the paginator's resolved values, including its default and
            # max_page_size, so K exactly represents the requested PageNumber.
            k = self.paginator.page.number * self.paginator.get_page_size(self.request)
            run_profile_activity_shadow(
                user=self.request.user, scope=scope, legacy=legacy, k=k,
                legacy_duration=legacy_duration,
            )
        return page

    def get_serializer_context(self):
        context = super().get_serializer_context()
        context["request"] = self.request
        return context


class FollowingVideoReactionsView(generics.ListAPIView):
    """Video comments published by users followed by the authenticated user."""

    permission_classes = [permissions.IsAuthenticated]
    serializer_class = FollowingVideoReactionSerializer
    pagination_class = DefaultPagination

    def get_queryset(self):
        followed_user_ids = Follow.objects.filter(
            follower=self.request.user,
        ).values("following_id")
        return (
            playable_video_comments(self.request.user)
            .filter(user_id__in=followed_user_ids)
            .exclude(user_id=self.request.user.id)
            .select_related("user", "user__profile", "movie")
            .with_reaction_stats(self.request.user)
            .order_by("-created_at", "-id")
        )


class UserProfileActivityView(generics.ListAPIView):
    """Return profile activity, optionally limited with ``activity_type``.

    Valid values are ``rating``, ``public_comment`` and
    ``public_comment_reaction``. Video reactions are available from
    ``/api/users/<username>/video-reactions/`` instead.
    """

    permission_classes = [permissions.AllowAny]
    serializer_class = SocialActivitySerializer

    def get_target(self):
        if hasattr(self, "_target"):
            return self._target
        target = get_object_or_404(User.objects.select_related("profile"), username=self.kwargs["username"])
        if has_restricted_viewer(target, self.request.user):
            raise PermissionDenied({"detail": "This profile is not available.", "code": "restricted_by_user"})
        if not can_view_user_profile(target, self.request.user):
            raise PermissionDenied("You do not have permission to view this profile.")
        self._target = target
        return target

    def list(self, request, *args, **kwargs):
        if request.query_params.get("activity_type") == SocialActivityFeedService.ACTIVITY_RATING:
            target = self.get_target()
            queryset = SocialActivityFeedService.rating_activity_queryset(
                actor_ids=[target.id], viewer=request.user
            )
            page = self.paginate_queryset(queryset)
            activities = SocialActivityFeedService.serialize_rating_queryset(page)
            serializer = self.get_serializer(activities, many=True)
            return self.get_paginated_response(serializer.data)
        return super().list(request, *args, **kwargs)

    def get_queryset(self):
        target = self.get_target()

        activity_type = self.request.query_params.get("activity_type")
        if activity_type == SocialActivityFeedService.ACTIVITY_VIDEO_REACTION_CREATED:
            raise ValidationError({
                "activity_type": [
                    "Use /api/users/<username>/video-reactions/ for video reactions."
                ]
            })
        if activity_type is not None and activity_type not in SocialActivityFeedService.PROFILE_ACTIVITY_TYPES:
            raise ValidationError({"activity_type": ["Invalid activity type."]})

        return SocialActivityFeedService.build_feed_for_actor(
            viewer=self.request.user,
            actor=target,
            activity_type=activity_type,
        )

    def get_serializer_context(self):
        context = super().get_serializer_context()
        context["request"] = self.request
        return context


class UserProfileVideoReactionsView(generics.ListAPIView):
    """Paginated video uploads for a profile, without building its full feed."""

    permission_classes = [permissions.AllowAny]
    serializer_class = SocialActivitySerializer
    pagination_class = DefaultPagination

    def get_target(self):
        if not hasattr(self, "_target"):
            self._target = get_object_or_404(
                User.objects.select_related("profile"),
                username=self.kwargs["username"],
            )
            if has_restricted_viewer(self._target, self.request.user):
                raise PermissionDenied({"detail": "This profile is not available.", "code": "restricted_by_user"})
            if not can_view_user_profile(self._target, self.request.user):
                raise PermissionDenied("You do not have permission to view this profile.")
        return self._target

    def get_queryset(self):
        return SocialActivityFeedService.video_reaction_created_queryset(
            actor=self.get_target(),
            viewer=self.request.user,
        )

    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset())
        page = self.paginate_queryset(queryset)
        videos = page if page is not None else queryset
        activities = SocialActivityFeedService.serialize_video_reaction_created_queryset(videos)
        serializer = self.get_serializer(activities, many=True)
        if page is not None:
            return self.get_paginated_response(serializer.data)
        return Response(serializer.data)


class MovieCommentsListCreateView(generics.ListCreateAPIView):
    serializer_class = CommentSerializer
    mention_pattern = re.compile(r"(?<!\w)@(?P<username>[\w.@+-]+)")

    def get_permissions(self):
        if self.request.method in permissions.SAFE_METHODS:
            return [permissions.AllowAny()]
        return [permissions.IsAuthenticated()]

    def get_queryset(self):
        queryset = (
            Comment.objects.visible().filter(
                movie_id=self.kwargs["pk"],
                visibility=Comment.VISIBILITY_PUBLIC,
            )
            .select_related("author", "author__profile", "movie", "target_user")
            .annotate(followers_count=Count("author__followers", distinct=True))
            .order_by("-followers_count", "-created_at", "-id")
        )
        queryset = filter_out_authors_who_blocked_viewer(queryset, self.request.user, author_field="author")
        return annotate_comments_for_user(queryset, self.request.user)

    def _get_mentioned_friend(self, body):
        friends = self._get_mentioned_friends(body)
        return friends[0] if friends else None

    def _resolve_mentioned_users(self, usernames):
        usernames = [username.strip().lstrip("@") for username in usernames]
        lookup = Q(pk__in=[])
        for username in set(usernames):
            lookup |= Q(username__iexact=username)
        users = list(User.objects.filter(lookup).select_related("profile"))
        result = []
        for username in usernames:
            exact = next((user for user in users if user.username == username), None)
            matches = [user for user in users if user.username.casefold() == username.casefold()]
            result.append(exact or (matches[0] if len(matches) == 1 else None))
        return result

    def _get_mentioned_friends(self, body):
        users = self._resolve_mentioned_users([match.group("username") for match in self.mention_pattern.finditer(body or "")])
        users = {user.pk: user for user in users if user and user.pk != self.request.user.pk}
        pairs = Friendship.objects.filter(status=Friendship.STATUS_ACCEPTED).filter(
            Q(user1=self.request.user, user2_id__in=users) | Q(user2=self.request.user, user1_id__in=users)
        ).values_list("user1_id", "user2_id")
        friend_ids = {pk for pair in pairs for pk in pair} - {self.request.user.pk}
        return [user for pk, user in users.items() if pk in friend_ids]

    def _resolve_mentioned_user(self, raw_username):
        username = (raw_username or "").strip().lstrip("@")
        if not username:
            return None

        exact_match = User.objects.filter(username=username).first()
        if exact_match is not None:
            return exact_match

        case_insensitive_matches = User.objects.filter(username__iexact=username)
        if case_insensitive_matches.count() == 1:
            return case_insensitive_matches.first()

        return None

    def _get_mentioned_friend_from_payload(self, data):
        username = (data.get("mentioned_username") or data.get("recipient_username") or "").strip()
        if not username:
            return None, False

        target_user = self._resolve_mentioned_user(username)
        if target_user is None or target_user == self.request.user:
            raise ValidationError({"mentioned_username": "Mentioned user is invalid."})

        friendship = Friendship.between(self.request.user, target_user).filter(
            status=Friendship.STATUS_ACCEPTED,
        ).first()
        if friendship is None:
            raise ValidationError({"mentioned_username": "You can only mention users who are your friends."})

        return target_user, True

    def _resolve_recipients(self, serializer, movie):
        data = serializer.validated_data
        reply_id = data.get("reply_to_comment_id")
        key = data.get("conversation_key")
        self._reply_group = False
        if reply_id or key:
            candidates = filter_comments_visible_to_user(
                Comment.objects.filter(movie=movie, visibility=Comment.VISIBILITY_MENTIONED)
                .select_related("author", "author__profile", "target_user", "target_user__profile")
                .prefetch_related("recipient_states__user__profile"), self.request.user,
            )
            if reply_id:
                original = get_object_or_404(candidates, pk=reply_id)
                contexts = original.conversation_contexts(self.request.user)
                if key:
                    contexts = [comment for comment in contexts if comment.conversation_key == key]
                elif len(contexts) > 1:
                    # Legacy sender replies must select one pair explicitly.
                    username = (data.get("mentioned_username") or data.get("recipient_username") or "").lstrip("@").casefold()
                    contexts = [comment for comment in contexts if comment.target_user.username.casefold() == username]
                if len(contexts) != 1:
                    raise ValidationError({"conversation_key": "Select a valid conversation for this reply."})
                original = contexts[0]
            else:
                original = next((context for comment in candidates for context in comment.conversation_contexts(self.request.user) if context.conversation_key == key), None)
                if original is None:
                    raise ValidationError({"conversation_key": "Conversation is unavailable."})
            self._reply_group = len(original.directed_participants()) > 2
            targets = [user for user in original.directed_participants() if user.pk != self.request.user.pk]
        elif "mentioned_usernames" in data:
            targets = []
            for target in self._resolve_mentioned_users(data["mentioned_usernames"]):
                if target is None or target == self.request.user:
                    raise ValidationError({"mentioned_usernames": "Mentioned user is invalid."})
                targets.append(target)
        else:
            target, explicit = self._get_mentioned_friend_from_payload(data)
            targets = [target] if explicit else self._get_mentioned_friends(data.get("body", ""))
            if explicit:
                targets.extend(self._get_mentioned_friends(data.get("body", "")))
        targets = list({user.pk: user for user in targets}.values())
        participants = [self.request.user, *targets]
        participant_ids = {user.pk for user in participants}
        accepted_pairs = {
            frozenset(pair) for pair in Friendship.objects.filter(
                status=Friendship.STATUS_ACCEPTED,
                user1_id__in=participant_ids, user2_id__in=participant_ids,
            ).values_list("user1_id", "user2_id")
        }
        for target in targets:
            if frozenset((self.request.user.pk, target.pk)) not in accepted_pairs:
                raise ValidationError({"mentioned_usernames": "You can only mention users who are your friends."})
        # One batch query checks restrictions across every participant pair.
        if UserVisibilityBlock.objects.filter(owner_id__in=participant_ids, blocked_user_id__in=participant_ids).exists():
            raise PermissionDenied({"code": "directed_message_restricted", "detail": "You cannot send a directed message to this user."})
        all_friends = len(accepted_pairs) == len(participant_ids) * (len(participant_ids) - 1) // 2
        if self._reply_group and not all_friends:
            raise ValidationError({"conversation_key": "All group participants must still be accepted friends."})
        self._individual_dispatch = len(targets) > 1 and not all_friends
        return targets

    def _persist_comment(self, serializer, movie, targets):
        with transaction.atomic():
            comment = serializer.save(
                author=self.request.user, movie=movie,
                target_user=targets[0] if targets else None,
                visibility=Comment.VISIBILITY_MENTIONED if targets else Comment.VISIBILITY_PUBLIC,
                is_read=not bool(targets),
                individual_dispatch=self._individual_dispatch,
            )
            DirectedCommentRecipient.objects.bulk_create([
                DirectedCommentRecipient(comment=comment, user=user) for user in targets
            ])
            comment._directed_recipients_cache = targets
            # The batch restriction validation above has already checked these pairs.
            for user in [self.request.user, *targets]:
                user.restricted_current_user = False
            for user in targets:
                UserNotification.objects.get_or_create(
                    recipient=user, actor=self.request.user, comment=comment,
                    type=UserNotification.TYPE_PRIVATE_MESSAGE,
                    defaults={"movie": movie, "target_tab": UserNotification.TARGET_PRIVATE_INBOX},
                )

    def perform_create(self, serializer):
        movie = get_object_or_404(Movie, pk=self.kwargs["pk"])
        self._persist_comment(serializer, movie, self._resolve_recipients(serializer, movie))

    def _save_directed_comment(self, serializer, movie):
        targets = self._resolve_recipients(serializer, movie)
        if not targets:
            raise ValidationError({"mentioned_username": "Directed comments require a valid friend mention."})
        self._persist_comment(serializer, movie, targets)



class MovieVideoCommentsListCreateView(generics.ListCreateAPIView):
    serializer_class = VideoCommentSerializer
    parser_classes = [MultiPartParser, FormParser]

    def get_serializer_class(self):
        if self.request.method == "POST":
            return VideoCommentUploadSerializer
        return VideoCommentSerializer

    def get_permissions(self):
        if self.request.method in permissions.SAFE_METHODS:
            return [permissions.AllowAny()]
        return [permissions.IsAuthenticated()]

    def get_queryset(self):
        return (
            playable_video_comments(self.request.user).filter(movie_id=self.kwargs["pk"])
            .select_related("user", "user__profile", "movie")
            .with_reaction_stats(self.request.user)
            .annotate(followers_count=Count("user__followers", distinct=True))
            .order_by("-followers_count", "-created_at", "-id")
        )

    def create(self, request, *args, **kwargs):
        if not settings.REACTION_VIDEO_UPLOADS_ENABLED:
            return Response(
                {
                    "detail": "La publicación de reacciones en video está temporalmente deshabilitada.",
                    "code": "reaction_video_uploads_disabled",
                },
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        movie = get_object_or_404(Movie, pk=self.kwargs["pk"])
        upload_serializer = self.get_serializer(data=request.data)
        upload_serializer.is_valid(raise_exception=True)
        uploaded_file = upload_serializer.validated_data["video"]
        metadata = validate_video_upload(uploaded_file)
        instance = VideoComment.objects.create(user=request.user, movie=movie, video=uploaded_file, **metadata)
        instance = VideoComment.objects.with_reaction_stats(request.user).get(pk=instance.pk)
        output_serializer = VideoCommentSerializer(instance, context=self.get_serializer_context())
        headers = self.get_success_headers(output_serializer.data)
        return Response(output_serializer.data, status=status.HTTP_201_CREATED, headers=headers)


class VideoCommentDetailView(generics.RetrieveDestroyAPIView):
    serializer_class = VideoCommentSerializer
    permission_classes = [permissions.IsAuthenticatedOrReadOnly]
    http_method_names = ["get", "delete", "head", "options"]

    def get_queryset(self):
        return playable_video_comments(self.request.user).select_related(
            "user", "user__profile", "movie"
        ).with_reaction_stats(self.request.user)

    def perform_destroy(self, instance):
        if instance.user_id != self.request.user.id:
            raise PermissionDenied("You cannot delete this video comment.")
        instance.delete()


class VideoCommentReactionView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get_video_comment(self, pk):
        queryset = playable_video_comments(self.request.user)
        return get_object_or_404(queryset, pk=pk)

    def response_data(self, video_comment):
        annotated = VideoComment.objects.with_reaction_stats(self.request.user).get(
            pk=video_comment.pk
        )
        return {
            "video_comment_id": video_comment.id,
            "my_reaction": annotated.my_reaction,
            "likes_count": annotated.likes_count,
            "dislikes_count": annotated.dislikes_count,
        }

    def put(self, request, pk):
        video_comment = self.get_video_comment(pk)
        serializer = VideoCommentReactionSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        reaction_type = serializer.validated_data["reaction"]

        with transaction.atomic():
            existing = VideoCommentReaction.objects.select_for_update().filter(
                video_comment=video_comment,
                user=request.user,
            ).first()
            if existing and existing.reaction_type == reaction_type:
                existing.delete()
            elif existing:
                existing.reaction_type = reaction_type
                existing.save(update_fields=["reaction_type", "updated_at"])
            else:
                existing = VideoCommentReaction.objects.create(
                    video_comment=video_comment,
                    user=request.user,
                    reaction_type=reaction_type,
                )
            current = VideoCommentReaction.objects.filter(
                video_comment=video_comment, user=request.user
            ).first()
            if request.user.id != video_comment.user_id and current:
                UserNotification.objects.update_or_create(
                    recipient=video_comment.user,
                    actor=request.user,
                    video_comment=video_comment,
                    type=UserNotification.TYPE_VIDEO_COMMENT_REACTION,
                    defaults={
                        "movie": video_comment.movie,
                        "target_tab": UserNotification.TARGET_ACTIVITY,
                        "reaction_type": current.reaction_type,
                        "is_read": False,
                        "read_at": None,
                    },
                )
        return Response(self.response_data(video_comment), status=status.HTTP_200_OK)

    def delete(self, request, pk):
        video_comment = self.get_video_comment(pk)
        VideoCommentReaction.objects.filter(
            video_comment=video_comment,
            user=request.user,
        ).delete()
        return Response(self.response_data(video_comment), status=status.HTTP_200_OK)


class ContentReportCreateView(generics.CreateAPIView):
    serializer_class = ContentReportCreateSerializer
    permission_classes = [permissions.IsAuthenticated]
    http_method_names = ["post", "options"]


class PostCommentsListCreateView(MovieCommentsListCreateView):
    deprecated_warning = '299 - "Deprecated endpoint. Use /api/movies/<pk>/comments/ instead."'

    def finalize_response(self, request, response, *args, **kwargs):
        response = super().finalize_response(request, response, *args, **kwargs)
        response["Warning"] = self.deprecated_warning
        return response


class CommentDetailView(generics.RetrieveUpdateDestroyAPIView):
    permission_classes = [permissions.IsAuthenticatedOrReadOnly, IsCommentAuthorOrReadOnly]
    serializer_class = CommentSerializer
    http_method_names = ["get", "put", "patch", "delete", "head", "options"]

    def get_queryset(self):
        queryset = Comment.objects.visible().select_related("author", "author__profile", "movie", "target_user")

        if self.request.method not in permissions.SAFE_METHODS:
            return annotate_comments_for_user(queryset.filter(author=self.request.user), self.request.user)

        return annotate_comments_for_user(
            filter_comments_visible_to_user(queryset, self.request.user),
            self.request.user,
        )


class ReceivedDirectedCommentsView(generics.ListAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = CommentSerializer

    def get_queryset(self):
        movie_id = self.request.query_params.get("movie_id")
        queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(self.request.user),
            )
            .select_related("author", "author__profile", "movie", "target_user")
            .order_by("-created_at", "-id")
        )
        if movie_id:
            queryset = queryset.filter(movie_id=movie_id)
        return annotate_comments_for_user(
            filter_valid_directed_comments(queryset),
            self.request.user,
        )


class SentDirectedCommentsView(generics.ListAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = CommentSerializer

    def get_queryset(self):
        movie_id = self.request.query_params.get("movie_id")
        queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                author=self.request.user,
            )
            .select_related("author", "author__profile", "movie", "target_user")
            .order_by("-created_at", "-id")
        )
        if movie_id:
            queryset = queryset.filter(movie_id=movie_id)
        return annotate_comments_for_user(
            filter_valid_directed_comments(queryset),
            self.request.user,
        )


class DirectedCommentsListView(MovieCommentsListCreateView):
    def get_permissions(self):
        return [permissions.IsAuthenticated()]

    permission_classes = [permissions.IsAuthenticated]
    serializer_class = CommentSerializer

    def perform_create(self, serializer):
        query_movie_id = self.request.query_params.get("movie_id")
        body_movie_id = self.request.data.get("movie_id")
        if query_movie_id and body_movie_id and str(query_movie_id) != str(body_movie_id):
            raise ValidationError({"movie_id": "Movie identifiers in query and body must match."})
        movie_id = query_movie_id or body_movie_id
        if not movie_id:
            raise ValidationError({"movie_id": "This field is required."})
        movie = get_object_or_404(Movie, pk=movie_id)
        self._save_directed_comment(serializer, movie)

    def get_queryset(self):
        movie_id = self.request.query_params.get("movie_id")
        queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
            )
            .filter(
                Q(author=self.request.user) | directed_recipient_q(self.request.user)
            )
            .select_related("author", "author__profile", "movie", "target_user")
            .order_by("-created_at", "-id")
        )
        if movie_id:
            queryset = queryset.filter(movie_id=movie_id)
        return annotate_comments_for_user(
            filter_valid_directed_comments(queryset),
            self.request.user,
        )


class MeMessagesView(generics.ListAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = MeMessageSerializer
    paginated_page_size = 10
    cursor_salt = "core.me-messages.cursor"

    def _message_queryset(self, user):
        return (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                target_user__isnull=False,
            )
            .filter(directed_recipient_q(user) | Q(author=user))
            .exclude(author=F("target_user"))
            .exclude(body="")
            .select_related(
                "author", "author__profile", "movie", "target_user", "target_user__profile",
            )
            .order_by("-created_at", "-id")
        )

    def _reaction_queryset(self, user):
        return (
            CommentReaction.objects.filter(comment__visibility=Comment.VISIBILITY_MENTIONED)
            .filter(
                Q(comment__author=user, user__isnull=False)
                | Q(user=user, comment__author__isnull=False)
            )
            .filter(comment__target_user__isnull=False)
            .exclude(user_id=F("comment__author_id"))
            .exclude(comment__author=F("comment__target_user"))
            .exclude(comment__body="")
            .select_related(
                "user", "user__profile", "comment", "comment__author",
                "comment__author__profile", "comment__movie", "comment__target_user",
            )
            .order_by("-created_at", "-id")
        )

    def _serialize_items(self, messages, reactions, request):
        from django.db.models import prefetch_related_objects
        prefetch_related_objects(messages, Prefetch("recipient_states", queryset=DirectedCommentRecipient.objects.select_related("user", "user__profile")))
        annotate_restricted_current_user_for_users(
            [participant for comment in messages for participant in comment.directed_participants()], request.user,
        )
        message_payloads = {
            item.id: payload
            for item, payload in zip(
                messages,
                MeMessageSerializer(messages, many=True, context={"request": request}).data,
            )
        }
        reaction_payloads = {
            item.id: {
                "id": f"private-reaction-{item.id}",
                "type": UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                "reaction_type": item.reaction_type,
                "reaction_value": item.reaction_type,
                "created_at": item.created_at.isoformat(),
                "actor": build_actor_payload(item.user, request),
                "movie": ({
                    "id": item.comment.movie.id,
                    "title_english": item.comment.movie.title_english,
                    "title_spanish": item.comment.movie.title_spanish,
                    "type": item.comment.movie.type,
                    "genre": item.comment.movie.genre,
                    "release_year": item.comment.movie.release_year,
                    "image": item.comment.movie.image,
                } if item.comment and item.comment.movie else None),
                "comment_id": item.comment_id,
                "comment_author": build_actor_payload(item.comment.author, request) if item.comment else None,
                "direction": "received" if item.comment and item.comment.author_id == request.user.id else "sent",
                "is_received_reaction": bool(item.comment and item.comment.author_id == request.user.id),
                "is_given_reaction": bool(item.user_id == request.user.id),
                "target_tab": UserNotification.TARGET_PRIVATE_INBOX,
                "message": ((
                    f"A {item.user.username} no le gustó tu mensaje"
                    if item.reaction_type == CommentReaction.REACT_DISLIKE
                    else f"A {item.user.username} le gustó tu mensaje"
                ) if item.comment and item.comment.author_id == request.user.id else (
                    f"No te gustó el mensaje de {item.comment.author.username}"
                    if item.reaction_type == CommentReaction.REACT_DISLIKE
                    else f"Te gustó el mensaje de {item.comment.author.username}"
                )),
                "is_read": True,
            }
            for item in reactions
        }
        return message_payloads, reaction_payloads

    @staticmethod
    def _sort_key(family, item):
        # Python sorts ascending, so negate the deterministic DESC components.
        return (-item.created_at.timestamp(), 0 if family == "message" else 1, -item.id)

    def _apply_cursor(self, queryset, family, cursor):
        if cursor is None:
            return queryset
        created_at, cursor_family, object_id = cursor
        older = Q(created_at__lt=created_at)
        if family == "message" and cursor_family == "message":
            older |= Q(created_at=created_at, id__lt=object_id)
        elif family == "reaction" and cursor_family == "message":
            older |= Q(created_at=created_at)
        elif family == "reaction" and cursor_family == "reaction":
            older |= Q(created_at=created_at, id__lt=object_id)
        return queryset.filter(older)

    def _decode_cursor(self, request):
        token = request.query_params.get("cursor")
        if not token:
            return None
        try:
            payload = signing.loads(token, salt=self.cursor_salt)
            family = payload["family"]
            if family not in {"message", "reaction"}:
                raise ValueError
            created_at = datetime.fromisoformat(payload["created_at"])
            if timezone.is_naive(created_at):
                raise ValueError
            return created_at, family, int(payload["id"])
        except (signing.BadSignature, KeyError, TypeError, ValueError):
            raise ValidationError({"cursor": "Invalid cursor."})

    def _paginated_list(self, request):
        cursor = self._decode_cursor(request)
        window = self.paginated_page_size + 1
        messages = list(self._apply_cursor(self._message_queryset(request.user), "message", cursor)[:window])
        reactions = list(self._apply_cursor(self._reaction_queryset(request.user), "reaction", cursor)[:window])
        merged = sorted(
            [("message", item) for item in messages] + [("reaction", item) for item in reactions],
            key=lambda pair: self._sort_key(*pair),
        )
        page = merged[:self.paginated_page_size]
        page_messages = [item for family, item in page if family == "message"]
        page_reactions = [item for family, item in page if family == "reaction"]
        message_payloads, reaction_payloads = self._serialize_items(page_messages, page_reactions, request)
        results = [
            message_payloads[item.id] if family == "message" else reaction_payloads[item.id]
            for family, item in page
        ]
        next_url = None
        if len(merged) > self.paginated_page_size:
            family, item = page[-1]
            token = signing.dumps(
                {"created_at": item.created_at.isoformat(), "family": family, "id": item.id},
                salt=self.cursor_salt,
                compress=True,
            )
            next_url = replace_query_param(request.build_absolute_uri(), "cursor", token)
        return Response({"next": next_url, "previous": None, "results": results})

    def list(self, request, *args, **kwargs):
        if request.query_params.get("paginated") == "1":
            return self._paginated_list(request)

        private_messages_qs = self._message_queryset(request.user)
        private_messages = list(private_messages_qs.prefetch_related(
            Prefetch("recipient_states", queryset=DirectedCommentRecipient.objects.select_related("user", "user__profile")),
        ))
        annotate_restricted_current_user_for_users(
            [user for comment in private_messages for user in comment.directed_participants()],
            request.user,
        )

        private_reactions_qs = self._reaction_queryset(request.user)
        private_reactions = list(private_reactions_qs)

        message_items = MeMessageSerializer(
            private_messages,
            many=True,
            context={"request": request},
        ).data
        reaction_items = [
            {
                "id": f"private-reaction-{item.id}",
                "type": UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                "reaction_type": item.reaction_type,
                "reaction_value": item.reaction_type,
                "created_at": item.created_at.isoformat(),
                "actor": build_actor_payload(item.user, request),
                "movie": (
                    {
                        "id": item.comment.movie.id,
                        "title_english": item.comment.movie.title_english,
                        "title_spanish": item.comment.movie.title_spanish,
                        "type": item.comment.movie.type,
                        "genre": item.comment.movie.genre,
                        "release_year": item.comment.movie.release_year,
                        "image": item.comment.movie.image,
                    }
                    if item.comment and item.comment.movie
                    else None
                ),
                "comment_id": item.comment_id,
                "comment_author": build_actor_payload(item.comment.author, request) if item.comment else None,
                "direction": "received" if item.comment and item.comment.author_id == request.user.id else "sent",
                "is_received_reaction": bool(item.comment and item.comment.author_id == request.user.id),
                "is_given_reaction": bool(item.user_id == request.user.id),
                "target_tab": UserNotification.TARGET_PRIVATE_INBOX,
                "message": (
                    (
                        f"A {item.user.username} no le gustó tu mensaje"
                        if item.reaction_type == CommentReaction.REACT_DISLIKE
                        else f"A {item.user.username} le gustó tu mensaje"
                    )
                    if item.comment and item.comment.author_id == request.user.id
                    else (
                        f"No te gustó el mensaje de {item.comment.author.username}"
                        if item.reaction_type == CommentReaction.REACT_DISLIKE
                        else f"Te gustó el mensaje de {item.comment.author.username}"
                    )
                ),
                "is_read": True,
            }
            for item in private_reactions
        ]

        items = sorted(
            [*message_items, *reaction_items],
            key=lambda payload: payload["created_at"],
            reverse=True,
        )
        return Response(items, status=status.HTTP_200_OK)


class MeMessagesSummaryView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get(self, request):
        queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(request.user),
            )
            .exclude(author=request.user)
            .select_related("target_user")
            .order_by("-created_at", "-id")
        )
        valid_ids = get_valid_directed_comment_ids(queryset)
        total_messages = len(valid_ids)
        unread_count = get_unread_private_message_count(request.user)

        return Response(
            {
                "has_unread_messages": unread_count > 0,
                "unread_count": unread_count,
                "total_messages": total_messages,
            }
        )


class MeMessagesMarkAsReadView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def post(self, request):
        queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(request.user, unread=True),
            )
            .exclude(author=request.user)
            .order_by("-created_at", "-id")
        )
        valid_ids = get_valid_directed_comment_ids(queryset)
        updated = 0
        if valid_ids:
            updated = mark_directed_read(request.user, valid_ids)
        return Response({"updated": updated})


class MeNotificationsView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    @staticmethod
    def _should_include_read(request):
        raw_include_read = request.query_params.get("include_read")
        if raw_include_read is None:
            return False
        return str(raw_include_read).strip().lower() in {"1", "true", "yes", "y", "on"}

    def get(self, request):
        include_read = self._should_include_read(request)
        unread_private_messages = get_unread_private_message_count(request.user)
        unread_reactions = get_current_reaction_notifications_queryset(request.user).filter(
            is_read=False,
            type__in=[
                UserNotification.TYPE_PUBLIC_COMMENT_REACTION,
                UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                UserNotification.TYPE_VIDEO_COMMENT_REACTION,
            ],
        ).count()

        pending_friend_requests = list(get_received_pending_friend_requests_queryset(request.user))
        friend_request_items = []
        unread_friend_requests = 0
        for friendship in pending_friend_requests:
            is_read = is_friend_request_notification_read(request.user, friendship)
            if is_read and not include_read:
                continue
            if not is_read:
                unread_friend_requests += 1
            actor_payload = build_actor_payload(friendship.requester, request)
            message = f"Tienes una solicitud de amistad de @{friendship.requester.username}"
            friend_request_items.append({
                "id": f"friend-request-{friendship.id}",
                "notification_id": f"friend-request-{friendship.id}",
                "type": UserNotification.TYPE_FRIEND_REQUEST_RECEIVED,
                "actor": actor_payload,
                "sender": actor_payload,
                "target_tab": UserNotification.TARGET_ACTIVITY,
                "target": "/profile-feed?friendsTab=pending",
                "context": {
                    "route": "/profile-feed?friendsTab=pending",
                    "friendsTab": "pending",
                },
                "message": message,
                "text": message,
                "friendship_id": friendship.id,
                "created_at": friendship.created_at,
                "is_read": is_read,
                "object": {
                    "friendship_id": friendship.id,
                    "sender": actor_payload,
                },
            })

        reaction_notifications = get_current_reaction_notifications_queryset(request.user).filter(
            type__in=[
                UserNotification.TYPE_PUBLIC_COMMENT_REACTION,
                UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                UserNotification.TYPE_VIDEO_COMMENT_REACTION,
            ]
        )
        if not include_read:
            reaction_notifications = reaction_notifications.filter(is_read=False)
        reaction_notifications = reaction_notifications.select_related(
            "actor", "actor__profile", "movie", "comment", "video_comment",
            "video_comment__user", "video_comment__user__profile",
        ).prefetch_related("comment__recipient_states__user").order_by("-created_at", "-id")
        reaction_items = [
            {
                "id": item.id,
                "notification_id": item.id,
                "conversation_key": (
                    item.comment.conversation_key_for(request.user, counterpart=item.actor)
                    if item.comment and item.comment.visibility == Comment.VISIBILITY_MENTIONED else None
                ),
                "type": item.type,
                "actor": build_actor_payload(item.actor, request),
                "target_tab": item.target_tab,
                "message": build_notification_message(item),
                "text": build_notification_message(item),
                "reaction_type": item.reaction_type,
                "reaction_value": item.reaction_type,
                "is_received_reaction": bool(
                    item.type in {
                        UserNotification.TYPE_PUBLIC_COMMENT_REACTION,
                        UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                        UserNotification.TYPE_VIDEO_COMMENT_REACTION,
                    }
                ),
                "is_given_reaction": False,
                "created_at": item.created_at,
                "is_read": item.is_read,
                "object": {
                    "comment_id": item.comment_id,
                    "video_comment_id": item.video_comment_id,
                    "comment_author": build_actor_payload(item.comment.author, request) if item.comment else None,
                    "video_owner": build_actor_payload(item.video_comment.user, request) if item.video_comment else None,
                    "movie": (
                        {
                            "id": item.movie.id,
                            "title_english": item.movie.title_english,
                            "title_spanish": item.movie.title_spanish,
                        }
                        if item.movie
                        else None
                    ),
                },
            }
            for item in reaction_notifications
        ]

        private_queryset = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(request.user),
            )
            .exclude(author=request.user)
            .select_related("author", "author__profile", "movie", "target_user")
            .order_by("-created_at", "-id")
        )
        if not include_read:
            private_queryset = private_queryset.filter(directed_recipient_q(request.user, unread=True))
        valid_private_messages = filter_valid_directed_comments(private_queryset).prefetch_related("recipient_states__user")
        private_items = [
            {
                "conversation_key": comment.conversation_key_for(request.user),
                "id": f"pm-{comment.id}",
                "notification_id": f"pm-{comment.id}",
                "type": UserNotification.TYPE_PRIVATE_MESSAGE,
                "actor": build_actor_payload(comment.author, request),
                "target_tab": UserNotification.TARGET_PRIVATE_INBOX,
                "message": f"Tienes un mensaje privado de {comment.author.username}",
                "created_at": comment.created_at,
                "is_read": comment.is_read_by(request.user),
                "object": {
                    "comment_id": comment.id,
                    "conversation_key": comment.conversation_key_for(request.user),
                    "movie": {
                        "id": comment.movie.id,
                        "title_english": comment.movie.title_english,
                        "title_spanish": comment.movie.title_spanish,
                    },
                },
            }
            for comment in valid_private_messages
        ]

        items = sorted(
            [*reaction_items, *private_items, *friend_request_items],
            key=lambda payload: payload["created_at"],
            reverse=True,
        )
        return Response(
            {
                "total_unread": unread_private_messages + unread_reactions + unread_friend_requests,
                "items": items,
            },
            status=status.HTTP_200_OK,
        )


class MeNotificationsMarkReadView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    @staticmethod
    def _parse_notification_identifier(raw_id):
        if raw_id is None:
            return (None, None)

        if isinstance(raw_id, int):
            return ("notification", raw_id)

        raw_value = str(raw_id).strip()
        if not raw_value:
            return (None, None)

        if raw_value.startswith("pm-"):
            try:
                return ("private_message", int(raw_value.split("pm-", 1)[1]))
            except (TypeError, ValueError):
                return (None, None)

        if ":" in raw_value:
            raw_prefix, raw_pk = raw_value.split(":", 1)
            normalized_prefix = raw_prefix.strip().lower()
            try:
                parsed_pk = int(raw_pk.strip())
            except (TypeError, ValueError):
                return (None, None)
            if normalized_prefix in {"pm", "private_message", "private-message"}:
                return ("private_message", parsed_pk)
            if normalized_prefix in {"notification", "notif", "n"}:
                return ("notification", parsed_pk)
            if normalized_prefix in {"friend_request", "friend-request", "friendship_request", "friendship-request"}:
                return ("friend_request", parsed_pk)
            return (None, None)

        if "-" in raw_value:
            raw_prefix, raw_pk = raw_value.rsplit("-", 1)
            normalized_prefix = raw_prefix.strip().lower()
            try:
                parsed_pk = int(raw_pk.strip())
            except (TypeError, ValueError):
                return (None, None)
            if normalized_prefix in {"pm", "private_message", "private-message"}:
                return ("private_message", parsed_pk)
            if normalized_prefix in {"notification", "notif", "n"}:
                return ("notification", parsed_pk)
            if normalized_prefix in {"friend_request", "friend-request", "friendship_request", "friendship-request"}:
                return ("friend_request", parsed_pk)
            return (None, None)

        try:
            return ("notification", int(raw_value))
        except (TypeError, ValueError):
            return (None, None)

    def post(self, request):
        notification_id = request.data.get("id")
        notification_ids = request.data.get("ids") or []
        raw_notification_ids_provided = bool(notification_ids) or notification_id is not None
        if notification_id is not None:
            notification_ids = [*notification_ids, notification_id]

        normalized_notification_ids = []
        normalized_private_message_ids = []
        normalized_friend_request_ids = []
        for raw_id in notification_ids:
            item_type, parsed_id = self._parse_notification_identifier(raw_id)
            if item_type == "private_message":
                normalized_private_message_ids.append(parsed_id)
                continue
            if item_type == "notification":
                normalized_notification_ids.append(parsed_id)
                continue
            if item_type == "friend_request":
                normalized_friend_request_ids.append(parsed_id)
                continue

        notification_type = request.data.get("type")
        target_tab = request.data.get("target_tab")

        notifications_qs = UserNotification.objects.filter(
            recipient=request.user,
            is_read=False,
        )
        if raw_notification_ids_provided and not normalized_notification_ids:
            notifications_qs = notifications_qs.none()
        elif normalized_notification_ids:
            notifications_qs = notifications_qs.filter(id__in=normalized_notification_ids)
        if notification_type:
            notifications_qs = notifications_qs.filter(type=notification_type)
        if target_tab:
            notifications_qs = notifications_qs.filter(target_tab=target_tab)
        normalized_private_message_ids.extend(notifications_qs.filter(
            type=UserNotification.TYPE_PRIVATE_MESSAGE, comment__isnull=False,
        ).values_list("comment_id", flat=True))
        notifications_updated = notifications_qs.update(is_read=True, read_at=timezone.now())

        friend_requests_updated = 0
        if normalized_friend_request_ids:
            friend_requests_updated = mark_friend_request_notifications_read(
                request.user,
                normalized_friend_request_ids,
            )

        messages_updated = 0
        private_message_ids = request.data.get("private_message_ids") or []
        raw_private_message_id = request.data.get("private_message_id")
        if raw_private_message_id is not None:
            private_message_ids = [*private_message_ids, raw_private_message_id]

        extra_private_message_ids = []
        for raw_id in private_message_ids:
            try:
                extra_private_message_ids.append(int(raw_id))
            except (TypeError, ValueError):
                continue
        normalized_private_message_ids.extend(extra_private_message_ids)

        should_mark_private_messages = (
            not normalized_notification_ids
            and not normalized_friend_request_ids
            and not notification_type
            and (not target_tab or target_tab == UserNotification.TARGET_PRIVATE_INBOX)
        )
        private_messages_qs = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(request.user, unread=True),
            )
            .exclude(author=request.user)
            .order_by("-created_at", "-id")
        )
        if normalized_private_message_ids:
            private_messages_qs = private_messages_qs.filter(id__in=normalized_private_message_ids)
        if should_mark_private_messages or normalized_private_message_ids:
            messages_updated = mark_directed_read(request.user, private_messages_qs.values_list("id", flat=True))

        updated_total = notifications_updated + messages_updated + friend_requests_updated

        return Response(
            {
                "updated": updated_total,
                "updated_notifications": notifications_updated + friend_requests_updated,
                "updated_private_messages": messages_updated,
            },
            status=status.HTTP_200_OK,
        )


class MeNotificationsMarkAllReadView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def post(self, request):
        notifications_updated = UserNotification.objects.filter(
            recipient=request.user,
            is_read=False,
        ).update(is_read=True, read_at=timezone.now())

        private_messages_qs = (
            Comment.objects.filter(
                visibility=Comment.VISIBILITY_MENTIONED,
                **directed_recipient_filter(request.user, unread=True),
            )
            .exclude(author=request.user)
            .order_by("-created_at", "-id")
        )
        friend_requests_updated = mark_friend_request_notifications_read(request.user)

        valid_private_message_ids = get_valid_directed_comment_ids(private_messages_qs)
        messages_updated = 0
        if valid_private_message_ids:
            messages_updated = mark_directed_read(request.user, valid_private_message_ids)

        return Response(
            {
                "updated": notifications_updated + messages_updated + friend_requests_updated,
                "updated_notifications": notifications_updated + friend_requests_updated,
                "updated_private_messages": messages_updated,
            },
            status=status.HTTP_200_OK,
        )


class MeNotificationsMarkReadBatchView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def post(self, request):
        raw_ids = request.data.get("ids")
        if not isinstance(raw_ids, list):
            return Response(
                {"detail": "ids must be a list of notification ids."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        normalized_notification_ids = []
        normalized_private_message_ids = []
        normalized_friend_request_ids = []
        for raw_id in raw_ids:
            item_type, parsed_id = MeNotificationsMarkReadView._parse_notification_identifier(raw_id)
            if item_type == "notification":
                normalized_notification_ids.append(parsed_id)
            elif item_type == "private_message":
                normalized_private_message_ids.append(parsed_id)
            elif item_type == "friend_request":
                normalized_friend_request_ids.append(parsed_id)

        if not normalized_notification_ids and not normalized_private_message_ids and not normalized_friend_request_ids:
            return Response(
                {
                    "updated": 0,
                    "updated_notifications": 0,
                    "updated_private_messages": 0,
                },
                status=status.HTTP_200_OK,
            )

        notifications_updated = 0
        if normalized_notification_ids:
            normalized_private_message_ids.extend(UserNotification.objects.filter(
                recipient=request.user, id__in=normalized_notification_ids,
                type=UserNotification.TYPE_PRIVATE_MESSAGE, comment__isnull=False,
            ).values_list("comment_id", flat=True))
            notifications_updated = UserNotification.objects.filter(
                recipient=request.user,
                is_read=False,
                id__in=normalized_notification_ids,
            ).update(is_read=True, read_at=timezone.now())

        friend_requests_updated = 0
        if normalized_friend_request_ids:
            friend_requests_updated = mark_friend_request_notifications_read(
                request.user,
                normalized_friend_request_ids,
            )

        messages_updated = 0
        if normalized_private_message_ids:
            private_messages_qs = (
                Comment.objects.filter(
                    visibility=Comment.VISIBILITY_MENTIONED,
                    **directed_recipient_filter(request.user, unread=True),
                    id__in=normalized_private_message_ids,
                )
                .exclude(author=request.user)
                .order_by("-created_at", "-id")
            )
            valid_private_message_ids = get_valid_directed_comment_ids(private_messages_qs)
            if valid_private_message_ids:
                messages_updated = mark_directed_read(request.user, valid_private_message_ids)

        return Response(
            {
                "updated": notifications_updated + messages_updated + friend_requests_updated,
                "updated_notifications": notifications_updated + friend_requests_updated,
                "updated_private_messages": messages_updated,
            },
            status=status.HTTP_200_OK,
        )


class MeNotificationsMarkContextReadView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def post(self, request):
        context = str(request.data.get("context") or "").strip().lower()
        if context not in {UserNotification.TARGET_PRIVATE_INBOX, UserNotification.TARGET_ACTIVITY}:
            return Response(
                {"detail": "context must be one of: private_inbox, activity."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        notifications_qs = UserNotification.objects.filter(
            recipient=request.user,
            is_read=False,
            target_tab=context,
        )
        if context == UserNotification.TARGET_PRIVATE_INBOX:
            notifications_qs = notifications_qs.filter(
                type__in=[
                    UserNotification.TYPE_PRIVATE_MESSAGE,
                    UserNotification.TYPE_PRIVATE_COMMENT_REACTION,
                ]
            )
        elif context == UserNotification.TARGET_ACTIVITY:
            notifications_qs = notifications_qs.filter(type__in=[
                UserNotification.TYPE_PUBLIC_COMMENT_REACTION,
                UserNotification.TYPE_VIDEO_COMMENT_REACTION,
            ])

        notifications_updated = notifications_qs.update(is_read=True, read_at=timezone.now())
        friend_requests_updated = 0
        if context == UserNotification.TARGET_ACTIVITY:
            friend_requests_updated = mark_friend_request_notifications_read(request.user)

        messages_updated = 0
        if context == UserNotification.TARGET_PRIVATE_INBOX:
            private_messages_qs = (
                Comment.objects.filter(
                    visibility=Comment.VISIBILITY_MENTIONED,
                    **directed_recipient_filter(request.user, unread=True),
                )
                .exclude(author=request.user)
                .order_by("-created_at", "-id")
            )
            valid_private_message_ids = get_valid_directed_comment_ids(private_messages_qs)
            if valid_private_message_ids:
                messages_updated = mark_directed_read(request.user, valid_private_message_ids)

        return Response(
            {
                "updated": notifications_updated + messages_updated + friend_requests_updated,
                "updated_notifications": notifications_updated + friend_requests_updated,
                "updated_private_messages": messages_updated,
            },
            status=status.HTTP_200_OK,
        )


class MovieDirectedCommentsListView(MovieCommentsListCreateView):
    def get_permissions(self):
        return [permissions.IsAuthenticated()]

    permission_classes = [permissions.IsAuthenticated]
    serializer_class = DirectedConversationSerializer
    pagination_class = DefaultPagination

    def get_serializer_class(self):
        if self.request.method == "POST":
            return CommentSerializer
        return DirectedConversationSerializer

    def get_queryset(self):
        queryset = (
            Comment.objects.filter(
                movie_id=self.kwargs["pk"],
                visibility=Comment.VISIBILITY_MENTIONED,
            )
            .filter(
                Q(author=self.request.user) | directed_recipient_q(self.request.user)
            )
            .select_related("author", "author__profile", "movie", "target_user", "target_user__profile")
            .order_by("-created_at", "-id")
        )
        valid_ids = get_valid_directed_comment_ids(queryset)
        if not valid_ids:
            return []

        directed_comments = list(
            annotate_comments_for_user(
                queryset.filter(id__in=valid_ids),
                self.request.user,
            )
        )
        directed_comments = [context for comment in directed_comments for context in comment.conversation_contexts(self.request.user)]
        annotate_restricted_current_user_for_users(
            [user for comment in directed_comments for user in (comment.author, comment.target_user)],
            self.request.user,
        )

        grouped = {}
        for comment in directed_comments:
            other_user = comment.target_user if comment.author_id == self.request.user.id else comment.author
            if not other_user:
                continue

            direction = "sent" if comment.author_id == self.request.user.id else "received"
            recipient = comment.target_user if comment.target_user_id else None
            conversation = grouped.setdefault(
                comment.conversation_key,
                {
                    "conversation_key": comment.conversation_key,
                    "participants": comment.directed_participants(),
                    "other_participants": [user for user in comment.directed_participants() if user.pk != self.request.user.pk],
                    "is_group": len(comment.directed_participants()) > 2,
                    "other_user": other_user,
                    "counterpart": other_user,
                    "recipient": recipient,
                    "direction": direction,
                    "last_message_at": comment.created_at,
                    "messages_preview": [],
                },
            )
            if comment.created_at > conversation["last_message_at"]:
                conversation["last_message_at"] = comment.created_at
                conversation["direction"] = direction
                conversation["recipient"] = recipient
            if len(conversation["messages_preview"]) < 1:
                conversation["messages_preview"].append(comment)

        conversations = sorted(
            grouped.values(),
            key=lambda item: (item["last_message_at"], item["other_user"].id),
            reverse=True,
        )
        for item in conversations:
            item["messages_endpoint"] = self.request.build_absolute_uri(
                f"/api/movies/{self.kwargs['pk']}/comments/directed/conversations/{item['other_user'].username}/messages/?conversation_key={item['conversation_key']}"
            )
        return conversations

    def list(self, request, *args, **kwargs):
        queryset = self.get_queryset()
        page = self.paginate_queryset(queryset)
        if page is not None:
            serializer = self.get_serializer(page, many=True)
            return self.get_paginated_response(serializer.data)
        serializer = self.get_serializer(queryset, many=True)
        return Response(serializer.data)

    def perform_create(self, serializer):
        movie = get_object_or_404(Movie, pk=self.kwargs["pk"])
        self._save_directed_comment(serializer, movie)


class DirectedConversationMessagesView(generics.ListAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = DirectedConversationMessageSerializer

    def get_queryset(self):
        movie_id = self.kwargs["pk"]
        other_user = get_object_or_404(User, username=self.kwargs["username"])
        queryset = Comment.objects.filter(
            movie_id=movie_id, visibility=Comment.VISIBILITY_MENTIONED,
        ).filter(Q(author=self.request.user) | directed_recipient_q(self.request.user)).select_related(
            "author", "author__profile", "movie", "target_user", "target_user__profile",
        ).order_by("-created_at", "-id")
        key = self.request.query_params.get("conversation_key")
        expected = key or f"movie:{movie_id}:participants:{'-'.join(str(pk) for pk in sorted([self.request.user.pk, other_user.pk]))}"
        comments = [
            context for comment in annotate_comments_for_user(queryset, self.request.user)
            if is_valid_directed_comment(comment)
            for context in comment.conversation_contexts(self.request.user)
            if context.conversation_key == expected
        ]
        annotate_restricted_current_user_for_users(
            [user for comment in comments for user in (comment.author, comment.target_user)],
            self.request.user,
        )
        return comments


class UserPostsListView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = PostListSerializer

    def get_queryset(self):
        user = get_object_or_404(User, username=self.kwargs["username"])
        if not can_view_user_profile(user, self.request.user):
            raise PermissionDenied("You do not have permission to view this profile.")
        
        qs = (
            Post.objects.filter(author=user)
            .with_rating_stats()
            .with_comment_stats()
            .select_related("author", "author__profile")
            .order_by("-created_at")
        )
        return qs.with_my_rating(self.request.user)



class MovieSearchView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = MovieSearchLightSerializer
    social_serializer_class = MovieSearchResultSerializer
    include_social_truthy_values = {"1", "true", "yes"}

    def include_social_fields(self):
        return self.request.query_params.get("include_social", "").lower() in self.include_social_truthy_values

    def get_serializer_class(self):
        if self.include_social_fields():
            return self.social_serializer_class
        return super().get_serializer_class()

    def _apply_filters(self, qs):
        if movie_type := self.request.query_params.get("type"):
            qs = qs.filter(type=movie_type)
        if genre := self.request.query_params.get("genre"):
            qs = qs.filter(genre__icontains=genre)
        if release_year := self.request.query_params.get("release_year"):
            qs = qs.filter(release_year=release_year)
        return qs

    def _build_title_boost_annotations(self, normalized_query):
        annotations = _build_title_boost_annotations(normalized_query)
        year_terms = [int(term) for term in split_search_terms(normalized_query) if term.isdigit()]
        year_filter = Q(release_year__in=year_terms) if year_terms else Q(pk__isnull=True)
        annotations["year_match"] = Case(
            When(year_filter, then=Value(1)),
            default=Value(0),
            output_field=IntegerField(),
        )
        return annotations

    def get_queryset(self):
        raw_query = (self.request.query_params.get("q") or self.request.query_params.get("search") or "").strip()
        if not raw_query:
            raise ValidationError({"q": "This query parameter is required."})

        user = self.request.user
        search_query = SearchQuery(
            Func(Value(raw_query), function="unaccent"),
            config="simple",
            search_type="websearch",
        )
        normalized_query = normalize_movie_search_text(raw_query)

        if self.include_social_fields():
            qs = Movie.objects.with_display_rating().with_my_rating(user)
            qs = qs.with_in_my_list(user).with_in_my_recommendations(user).with_comment_stats().select_related("author", "author__profile").annotate(
                general_rating=F("display_rating"),
            )
            qs = qs.with_following_rating_stats(user)
        else:
            qs = Movie.objects.with_display_rating().only(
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
            )
        qs = self._apply_filters(qs)
        # SearchVectorField can be queried like an annotated SearchVector;
        # this compiles to PostgreSQL @@ and uses the GIN index.
        qs = qs.filter(search_vector=search_query)
        qs = qs.annotate(
            search_rank=SearchRank(
                F("search_vector"),
                search_query,
                weights=[0.03, 0.12, 0.40, 1.00],
                normalization=32,
            ),
            **self._build_title_boost_annotations(normalized_query),
        )

        release_year_desc = F("release_year").desc(nulls_last=True)
        return qs.order_by(
            "-exact_title_match",
            "-complete_word_title_match",
            "-prefix_title_match",
            "-year_match",
            "-search_rank",
            F("external_rating").desc(nulls_last=True),
            "-external_votes",
            release_year_desc,
            "-id",
        )


class MovieListView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = MovieListSerializer

    autocomplete_truthy_values = {"1", "true", "yes"}

    def is_autocomplete_request(self):
        return self.request.query_params.get("autocomplete", "").lower() in self.autocomplete_truthy_values

    def get_serializer_class(self):
        if self.is_autocomplete_request():
            return MovieAutocompleteSerializer
        return MovieListSerializer

    def get_paginator(self):
        if self.is_autocomplete_request():
            if not hasattr(self, "_autocomplete_paginator"):
                self._autocomplete_paginator = AutocompletePagination()
            return self._autocomplete_paginator
        return super().get_paginator()

    def _apply_common_filters(self, qs):
        if movie_type := self.request.query_params.get("type"):
            qs = qs.filter(type=movie_type)
        if genre := self.request.query_params.get("genre"):
            qs = qs.filter(genre__icontains=genre)
        if release_year := self.request.query_params.get("release_year"):
            qs = qs.filter(release_year=release_year)
        return qs

    def _get_autocomplete_base_queryset(self):
        qs = Movie.objects.only(
            "id",
            "title_english",
            "title_spanish",
            "type",
            "release_year",
            "image",
            "genre",
            "director",
            "cast_members",
        )
        return self._apply_common_filters(qs)

    def _get_autocomplete_page_size(self):
        paginator = self.get_paginator()
        page_size = paginator.get_page_size(self.request) if paginator else None
        return page_size or AutocompletePagination.page_size

    def _get_autocomplete_page_number(self):
        page_number = self.request.query_params.get(self.get_paginator().page_query_param, 1)
        if page_number in self.get_paginator().last_page_strings:
            return 1
        try:
            return max(1, int(page_number))
        except (TypeError, ValueError):
            return 1

    def _build_autocomplete_page_url(self, page_number):
        if page_number < 1:
            return None
        url = self.request.build_absolute_uri()
        if page_number == 1:
            return remove_query_param(url, self.get_paginator().page_query_param)
        return replace_query_param(url, self.get_paginator().page_query_param, page_number)

    def list(self, request, *args, **kwargs):
        if not self.is_autocomplete_request():
            return super().list(request, *args, **kwargs)

        search = request.query_params.get("search") or request.query_params.get("q")
        if not search:
            return super().list(request, *args, **kwargs)

        page_size = self._get_autocomplete_page_size()
        page_number = self._get_autocomplete_page_number()
        offset = (page_number - 1) * page_size
        base_queryset = self._get_autocomplete_base_queryset()

        fast_queryset = build_movie_autocomplete_fast_queryset(base_queryset, search)
        fast_count = fast_queryset.count()

        page_results = []
        if offset < fast_count:
            page_results = list(fast_queryset[offset:offset + page_size])

        total_count = fast_count
        if len(page_results) < page_size:
            extended_queryset = build_movie_autocomplete_extended_queryset(
                base_queryset,
                search,
                fast_queryset=fast_queryset,
            )
            extended_count = extended_queryset.count()
            total_count += extended_count

            extended_offset = max(0, offset - fast_count)
            remaining = page_size - len(page_results)
            page_results.extend(
                extended_queryset[extended_offset:extended_offset + remaining]
            )

        serializer = self.get_serializer(page_results, many=True)
        next_url = None
        if offset + len(page_results) < total_count:
            next_url = self._build_autocomplete_page_url(page_number + 1)
        previous_url = None
        if page_number > 1:
            previous_url = self._build_autocomplete_page_url(page_number - 1)

        return Response({
            "count": total_count,
            "next": next_url,
            "previous": previous_url,
            "results": serializer.data,
        })

    def get_autocomplete_queryset(self):
        qs = self._get_autocomplete_base_queryset()

        search = self.request.query_params.get("search") or self.request.query_params.get("q")
        if search:
            text_terms, year_terms = _split_autocomplete_search_terms(search)
            qs = _apply_autocomplete_year_filters(qs, year_terms)
            if not text_terms:
                release_year_desc = F("release_year").desc(nulls_last=True)
                return qs.order_by("title_english", release_year_desc, "-id")
            return apply_movie_autocomplete_search(qs, " ".join(text_terms))

        release_year_desc = F("release_year").desc(nulls_last=True)
        return qs.order_by("title_english", release_year_desc, "-id")

    def get_queryset(self):
        if self.is_autocomplete_request():
            return self.get_autocomplete_queryset()

        user = self.request.user
        has_preferences = user.is_authenticated and UserTasteProfile.objects.filter(
            user_id=user.id,
            ratings_count__gt=0,
        ).exists()
        if user.is_authenticated:
            qs = Movie.objects.feed_for_user(user, include_recommendation_score=has_preferences)
        else:
            qs = Movie.objects.with_display_rating().with_my_rating(user)

        qs = qs.with_in_my_list(user).with_in_my_recommendations(user).with_comment_stats().select_related("author", "author__profile").annotate(
            general_rating=F("display_rating"),
        )
        qs = qs.with_following_rating_stats(user)
        qs = self._apply_common_filters(qs)

        if search := self.request.query_params.get("search"):
            qs = apply_movie_search(qs, search)

        release_year_desc = F("release_year").desc(nulls_last=True)
        if user.is_authenticated:
            search_ordering = ["-search_relevance"] if search else []
            return qs.order_by(
                *search_ordering,
                "-recommendation_score",
                "-ranking_confidence_score",
                "-display_rating",
                release_year_desc,
                "-id",
            )

        search_ordering = ["-search_relevance"] if search else []
        return qs.order_by(*search_ordering, "-display_rating", release_year_desc, "-created_at", "-id")


class MovieDetailView(generics.RetrieveAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = MovieListSerializer
    lookup_field = "pk"
    anonymous_cache_timeout = 60 * 5

    def get_queryset(self):
        user = self.request.user
        qs = Movie.objects.with_display_rating().with_my_rating(user)
        qs = qs.with_in_my_list(user).with_in_my_recommendations(user).with_comment_stats().select_related("author", "author__profile").annotate(
            general_rating=F("display_rating"),
        )
        return qs.with_following_rating_stats(user)

    def retrieve(self, request, *args, **kwargs):
        if request.user.is_authenticated:
            return super().retrieve(request, *args, **kwargs)

        cache_key = f"movie-detail:v1:anonymous:{kwargs.get(self.lookup_url_kwarg or self.lookup_field)}"
        cached_payload = cache.get(cache_key)
        if cached_payload is not None:
            return Response(cached_payload)

        response = super().retrieve(request, *args, **kwargs)
        cache.set(cache_key, response.data, self.anonymous_cache_timeout)
        return response


class MyMovieListView(generics.ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = MyMovieListItemSerializer

    def get_queryset(self):
        return MovieListItem.objects.filter(user=self.request.user).select_related("movie").order_by("-created_at", "-id")


class MovieCreditsView(APIView):
    permission_classes = [AllowAny]

    def get(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)

        try:
            payload = get_movie_credits_payload(movie)
        except TMDbServiceError as exc:
            logger.warning("TMDb credits request failed for Movie(id=%s): %s", movie.id, exc)
            payload = build_local_credits_payload(movie)

        serializer = MovieCreditsSerializer(payload)
        return Response(serializer.data, status=status.HTTP_200_OK)


class TMDbPersonDetailView(APIView):
    permission_classes = [AllowAny]

    def get(self, request, person_id):
        try:
            payload = get_person_payload(person_id)
        except TMDbServiceError as exc:
            logger.warning("TMDb person request failed for person_id=%s: %s", person_id, exc)
            payload = build_minimal_person_payload(person_id)

        serializer = TMDbPersonBriefSerializer(payload)
        return Response(serializer.data, status=status.HTTP_200_OK)


class MovieTrailerView(APIView):
    permission_classes = [AllowAny]

    def get(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)

        try:
            payload = get_movie_trailer_payload(movie, request.query_params.get("country"))
        except TMDbServiceError as exc:
            logger.warning("TMDb trailer request failed for Movie(id=%s): %s", movie.id, exc)
            payload = {
                "trailer_url": None,
                "watch_url": None,
                "youtube_key": None,
                "language": None,
                "source": "tmdb",
                "available": False,
            }

        return Response(payload, status=status.HTTP_200_OK)


class MovieWatchProvidersView(APIView):
    permission_classes = [AllowAny]

    def get(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)
        country = normalize_country_code(request.query_params.get("country"))

        try:
            payload = get_movie_watch_providers(movie, country)
        except TMDbServiceError as exc:
            logger.warning("TMDb watch providers request failed for Movie(id=%s): %s", movie.id, exc)
            payload = build_empty_watch_provider_payload(movie, country)

        serializer = MovieWatchProvidersSerializer(payload)
        return Response(serializer.data, status=status.HTTP_200_OK)


class MovieListToggleView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)
        _, created = MovieListItem.objects.get_or_create(user=request.user, movie=movie)
        return Response({"movie_id": movie.id, "is_in_my_list": True, "created": created}, status=status.HTTP_200_OK)

    def delete(self, request, pk):
        deleted_count, _ = MovieListItem.objects.filter(user=request.user, movie_id=pk).delete()
        return Response({"movie_id": pk, "is_in_my_list": False, "deleted": deleted_count > 0}, status=status.HTTP_200_OK)


class MyMovieRecommendationsView(generics.ListAPIView):
    permission_classes = [IsAuthenticated]
    serializer_class = MyMovieRecommendationItemSerializer

    def get_queryset(self):
        return MovieRecommendationItem.objects.filter(user=self.request.user).select_related("movie").order_by("-created_at", "-id")


class UserMovieRecommendationsView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = UserMovieRecommendationItemSerializer

    def get_queryset(self):
        target = get_object_or_404(
            User.objects.select_related("profile"),
            username=self.kwargs["username"],
        )
        if not can_view_user_profile(target, self.request.user):
            raise PermissionDenied("You do not have permission to view this profile.")

        return MovieRecommendationItem.objects.filter(user=target).select_related("movie").order_by("-created_at", "-id")


class MovieRecommendationToggleView(APIView):
    permission_classes = [IsAuthenticated]

    def post(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)
        created = set_recommendation(request.user, movie.pk, True)
        return Response({"movie_id": movie.id, "is_in_my_recommendations": True, "created": created}, status=status.HTTP_200_OK)

    def delete(self, request, pk):
        deleted_count = set_recommendation(request.user, pk, False)
        return Response({"movie_id": pk, "is_in_my_recommendations": False, "deleted": deleted_count > 0}, status=status.HTTP_200_OK)


class ProfileFavoritesView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get(self, request):
        favorites = list(
            ProfileFavoriteMovie.objects.filter(user=request.user)
            .select_related("movie")
            .order_by("slot")
        )
        movie_ids = [favorite.movie_id for favorite in favorites]
        movie_payload_by_id = build_profile_favorite_movie_payload_by_id(request.user, movie_ids)
        movie_id_by_slot = {favorite.slot: favorite.movie_id for favorite in favorites}

        payload = [
            {
                "slot": slot,
                "movie": movie_payload_by_id.get(movie_id_by_slot.get(slot)),
            }
            for slot in (1, 2, 3)
        ]
        return Response(ProfileFavoriteSlotSerializer(payload, many=True).data, status=status.HTTP_200_OK)


class UserProfileFavoritesView(APIView):
    permission_classes = [permissions.AllowAny]

    def get(self, request, username):
        target = get_object_or_404(
            User.objects.select_related("profile"),
            username=username,
        )
        if has_restricted_viewer(target, request.user):
            raise PermissionDenied({"detail": "This profile is not available.", "code": "restricted_by_user"})
        if not can_view_user_profile(target, request.user):
            raise PermissionDenied("You do not have permission to view this profile.")

        favorites = list(
            ProfileFavoriteMovie.objects.filter(user=target)
            .select_related("movie")
            .order_by("slot")
        )
        movie_ids = [favorite.movie_id for favorite in favorites]
        movie_payload_by_id = build_profile_favorite_movie_payload_by_id(
            request.user,
            movie_ids,
            perspective_user=target,
        )
        movie_id_by_slot = {favorite.slot: favorite.movie_id for favorite in favorites}

        payload = [
            {
                "slot": slot,
                "movie": movie_payload_by_id.get(movie_id_by_slot.get(slot)),
            }
            for slot in (1, 2, 3)
        ]
        return Response(ProfileFavoriteSlotSerializer(payload, many=True).data, status=status.HTTP_200_OK)


class ProfilePrivacyView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get(self, request):
        serializer = PrivacySettingsSerializer(request.user.profile)
        return Response(serializer.data, status=status.HTTP_200_OK)

    @transaction.atomic
    def patch(self, request):
        profile = Profile.objects.select_for_update().get(user=request.user)
        serializer = PrivacySettingsSerializer(profile, data=request.data, partial=True)
        serializer.is_valid(raise_exception=True)
        serializer.save()
        return Response(serializer.data, status=status.HTTP_200_OK)


class ProfilePrivacyBlockedUsersView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get(self, request):
        raw_query = request.query_params.get("q")
        if raw_query is not None:
            query = UserSearchView._normalize_query(raw_query)
            if not query:
                return Response([], status=status.HTTP_200_OK)
            already_restricted_ids = UserVisibilityBlock.objects.filter(
                owner=request.user,
            ).values_list("blocked_user_id", flat=True)
            candidates = (
                User.objects.filter(username__icontains=query, is_staff=False, is_superuser=False)
                .exclude(id=request.user.id)
                .exclude(id__in=already_restricted_ids)
                .order_by("username")[: UserSearchView.RESULTS_LIMIT]
            )
            return Response(UserSearchSerializer(candidates, many=True).data, status=status.HTTP_200_OK)

        blocks = UserVisibilityBlock.objects.filter(owner=request.user).select_related("blocked_user")
        return Response(UserVisibilityBlockSerializer(blocks, many=True).data, status=status.HTTP_200_OK)

    def post(self, request):
        serializer = CreateUserVisibilityBlockSerializer(data=request.data, context={"request": request})
        serializer.is_valid(raise_exception=True)
        block = serializer.save()
        return Response(
            UserVisibilityBlockSerializer(block).data,
            status=status.HTTP_201_CREATED,
        )


class ProfilePrivacyBlockedUserDetailView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def delete(self, request, user_id):
        deleted, _ = UserVisibilityBlock.objects.filter(
            owner=request.user,
            blocked_user_id=user_id,
        ).delete()
        if not deleted:
            return Response({"detail": "Blocked user not found."}, status=status.HTTP_404_NOT_FOUND)
        return Response(status=status.HTTP_204_NO_CONTENT)


class ProfileFavoriteSlotDetailView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    @staticmethod
    def _validate_slot(slot):
        if slot not in (1, 2, 3):
            raise ValidationError({"slot": "Slot must be 1, 2, or 3."})

    def put(self, request, slot):
        self._validate_slot(slot)
        serializer = ProfileFavoriteSlotWriteSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        movie = serializer.validated_data["movie"]

        duplicated_movie = ProfileFavoriteMovie.objects.filter(
            user=request.user,
            movie=movie,
        ).exclude(slot=slot).exists()
        if duplicated_movie:
            raise ValidationError({"movie_id": "This movie is already assigned to another slot."})

        ProfileFavoriteMovie.objects.update_or_create(
            user=request.user,
            slot=slot,
            defaults={"movie": movie},
        )
        movie_payload = build_profile_favorite_movie_payload_by_id(request.user, [movie.id]).get(movie.id)
        response_payload = {"slot": slot, "movie": movie_payload}
        return Response(ProfileFavoriteSlotSerializer(response_payload).data, status=status.HTTP_200_OK)

    def delete(self, request, slot):
        self._validate_slot(slot)
        ProfileFavoriteMovie.objects.filter(user=request.user, slot=slot).delete()
        return Response(status=status.HTTP_204_NO_CONTENT)


class FeedMoviesView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = MovieListSerializer
    pagination_class = FeedMoviesPagination
    FEED_PAGE_CACHE_TTL_SECONDS = 120
    FEED_COUNT_CACHE_TTL_SECONDS = 120
    FEED_DEFAULT_PAGE_FALLBACK = 450

    def _is_feed_profiling_enabled(self):
        query_flag = self.request.query_params.get("profile_feed", "").lower() in {"1", "true", "yes"}
        return bool(getattr(settings, "FEED_PROFILING_ENABLED", False) or query_flag)

    def _should_log_explain(self):
        return self.request.query_params.get("profile_explain", "").lower() in {"1", "true", "yes"}

    def _record_profile_timing(self, key, elapsed_seconds):
        if not getattr(self, "_feed_profile_enabled", False):
            return
        self._feed_profile_timings[key] = round(elapsed_seconds, 6)

    def _record_profile_marker(self, key, value):
        if not getattr(self, "_feed_profile_enabled", False):
            return
        self._feed_profile_timings[key] = value

    def _log_feed_profile_summary(self):
        if not getattr(self, "_feed_profile_enabled", False):
            return
        logger.info(
            "feed.movies.profile user_id=%s params=%s timings=%s",
            getattr(self.request.user, "id", None),
            dict(self.request.query_params),
            self._feed_profile_timings,
        )

    def _log_profile_sql(self, label, queryset):
        if not getattr(self, "_feed_profile_enabled", False):
            return
        try:
            logger.info("feed.movies.profile.sql %s=%s", label, str(queryset.query))
        except Exception as exc:
            logger.warning("feed.movies.profile.sql_failed label=%s error=%s", label, exc)

    def _log_profile_explain(self, label, queryset):
        if not (getattr(self, "_feed_profile_enabled", False) and self._should_log_explain()):
            return
        try:
            explain_start = perf_counter()
            explain_text = queryset.explain(analyze=True, buffers=True)
            self._record_profile_timing(f"{label}_explain_analyze_seconds", perf_counter() - explain_start)
            logger.info("feed.movies.profile.explain %s=\n%s", label, explain_text)
        except Exception as exc:
            logger.warning("feed.movies.profile.explain_failed label=%s error=%s", label, exc)

    def _build_pool_filtered_queryset(self, include_search_relevance):
        if not hasattr(self, "_feed_pool_filtered_qs"):
            pool_payload = self._get_pool_payload()
            rotated_ids = pool_payload.ordered_ids
            if not rotated_ids:
                self._feed_pool_filtered_qs = Movie.objects.none()
                self._filtered_rotated_ids = []
                return self._feed_pool_filtered_qs

            queryset = Movie.objects.filter(id__in=rotated_ids)
            if self.request.query_params.get("exclude_rated", "true").lower() != "false":
                queryset = queryset.exclude(movie_ratings__user_id=self.request.user.id)
            if search := self.request.query_params.get("search"):
                queryset = apply_movie_search(queryset, search, include_relevance=include_search_relevance)
            if movie_type := self.request.query_params.get("type"):
                queryset = queryset.filter(type=movie_type)

            queryset = apply_feed_genre_filters(queryset, parse_feed_genre_filters(self.request))
            allowed_ids = set(queryset.values_list("id", flat=True))
            self._filtered_rotated_ids = [movie_id for movie_id in rotated_ids if movie_id in allowed_ids]
            self._feed_pool_filtered_qs = queryset
        return self._feed_pool_filtered_qs

    def _build_feed_count_cache_key(self):
        genres = parse_feed_genre_filters(self.request)
        pool_payload = self._get_pool_payload()
        return "|".join(
            [
                "feed_movies_count_v3",
                f"user:{self.request.user.id}",
                f"pool_date:{pool_payload.pool.pool_date.isoformat()}",
                f"pool_version:{pool_payload.pool.pool_version}",
                f"search:{(self.request.query_params.get('search') or '').strip().lower()}",
                f"type:{(self.request.query_params.get('type') or '').strip().lower()}",
                f"genres:{','.join(genres)}",
                f"exclude_rated:{self.request.query_params.get('exclude_rated', 'true').lower()}",
            ]
        )

    def get_feed_total_count(self):
        if hasattr(self, "_feed_total_count"):
            return self._feed_total_count

        count_cache_key = self._build_feed_count_cache_key()
        cached_count = cache.get(count_cache_key)
        if cached_count is not None:
            self._record_profile_marker("count_cache", "hit")
            self._record_profile_marker("count_cache_key", count_cache_key)
            self._feed_total_count = int(cached_count)
            return self._feed_total_count

        self._record_profile_marker("count_cache", "miss")
        start = perf_counter()
        self._build_pool_filtered_queryset(include_search_relevance=False)
        total_count = len(getattr(self, "_filtered_rotated_ids", []))
        self._record_profile_timing("paginated_count_query_seconds", perf_counter() - start)
        cache.set(count_cache_key, total_count, timeout=self.FEED_COUNT_CACHE_TTL_SECONDS)
        self._record_profile_marker("count_cache_key", count_cache_key)
        self._feed_total_count = int(total_count)
        return self._feed_total_count

    def _resolve_page_size(self):
        paginator = self.paginator
        if not paginator:
            return self.FEED_DEFAULT_PAGE_FALLBACK
        page_size = paginator.get_page_size(self.request)
        if page_size:
            return int(page_size)
        return int(getattr(paginator, "page_size", self.FEED_DEFAULT_PAGE_FALLBACK))

    def _resolve_page_number(self):
        raw_page = self.request.query_params.get("page", 1)
        try:
            page_number = int(raw_page)
        except (TypeError, ValueError):
            return 1
        return max(page_number, 1)

    def _resolve_rotation_bucket(self):
        return int(timezone.now().timestamp() // 7200)

    def _get_pool_payload(self):
        if hasattr(self, "_pool_payload"):
            return self._pool_payload
        def pool_profiler(key, value, marker=False):
            if marker:
                self._record_profile_marker(key, value)
            else:
                self._record_profile_timing(key, value)

        service = DailyFeedPoolService(user=self.request.user, profiler=pool_profiler)
        start = perf_counter()
        payload = service.get_rotated_ids(rotation_bucket=self._resolve_rotation_bucket())
        self._record_profile_timing("pool_resolve_seconds", perf_counter() - start)
        self._record_profile_marker("pool_date", payload.pool.pool_date.isoformat())
        self._pool_payload = payload
        return payload

    def _build_feed_cache_key(self):
        genres = parse_feed_genre_filters(self.request)
        pool_payload = self._get_pool_payload()
        taste_profile = UserTasteProfile.objects.filter(user_id=self.request.user.id).values_list("last_updated_at", flat=True).first()
        profile_version = int(taste_profile.timestamp()) if taste_profile else 0
        return "|".join(
            [
                "feed_movies_v3",
                f"user:{self.request.user.id}",
                f"pool_date:{pool_payload.pool.pool_date.isoformat()}",
                f"pool_version:{pool_payload.pool.pool_version}",
                f"page:{self._resolve_page_number()}",
                f"page_size:{self._resolve_page_size()}",
                f"search:{(self.request.query_params.get('search') or '').strip().lower()}",
                f"type:{(self.request.query_params.get('type') or '').strip().lower()}",
                f"genres:{','.join(genres)}",
                f"exclude_rated:{self.request.query_params.get('exclude_rated', 'true').lower()}",
                f"rotation:{self._resolve_rotation_bucket()}",
                f"profile_version:{profile_version}",
            ]
        )

    def get_queryset(self):
        if not self.request.user.is_authenticated:
            # Keep pagination over the public catalogue deliberately lean.  In
            # production this queryset contains close to one million rows: if
            # rating aggregates are attached here, Django's paginator includes
            # them in its COUNT and PostgreSQL reaches the statement timeout.
            queryset = Movie.objects.all()
            if search := self.request.query_params.get("search"):
                queryset = apply_movie_search(queryset, search)
            if movie_type := self.request.query_params.get("type"):
                queryset = queryset.filter(type=movie_type)
            queryset = apply_feed_genre_filters(queryset, parse_feed_genre_filters(self.request))
            # ``display_rating`` is the value exposed by the feed, but it
            # includes aggregate user ratings and cannot safely rank the full
            # public catalogue.  ``external_rating`` is its persisted public
            # catalogue input, so it can use the matching database index.
            # NULLIF also treats both supported "no poster" representations
            # (NULL and an empty URLField) alike.
            return queryset.only("id").order_by(
                F("external_rating").desc(nulls_last=True),
                NullIf("image", Value("")).desc(nulls_last=True),
                "-id",
            )

        self._feed_profile_enabled = self._is_feed_profiling_enabled()
        if self._feed_profile_enabled and not hasattr(self, "_feed_profile_timings"):
            self._feed_profile_timings = {}

        base_start = perf_counter()
        self._build_pool_filtered_queryset(include_search_relevance=True)
        ordered_ids = getattr(self, "_filtered_rotated_ids", [])
        self._record_profile_timing("pool_filter_build_seconds", perf_counter() - base_start)
        if not ordered_ids:
            return Movie.objects.none()

        ordering_case = Case(
            *[When(id=movie_id, then=position) for position, movie_id in enumerate(ordered_ids)],
            output_field=IntegerField(),
        )
        order_start = perf_counter()
        ordered_queryset = (
            Movie.objects.filter(id__in=ordered_ids)
            .with_display_rating()
            .annotate(general_rating=F("display_rating"))
            .with_in_my_list(self.request.user)
            .with_in_my_recommendations(self.request.user)
            .with_following_rating_stats(self.request.user)
            .select_related("author", "author__profile")
            .order_by(ordering_case)
        )
        self._record_profile_timing("final_order_by_build_seconds", perf_counter() - order_start)
        return ordered_queryset

    def _hydrate_page_metrics(self, page_items):
        if not page_items:
            return

        movie_ids = [movie.id for movie in page_items]
        comments_count_by_movie = dict(
            Comment.objects.visible().filter(movie_id__in=movie_ids)
            .values_list("movie_id")
            .annotate(total=Count("id"))
        )
        ratings_by_movie = dict(
            MovieRating.objects.filter(user_id=self.request.user.id, movie_id__in=movie_ids)
            .values_list("movie_id", "score")
        )

        for movie in page_items:
            movie.comments_count = comments_count_by_movie.get(movie.id, 0)
            movie.my_rating = ratings_by_movie.get(movie.id)

    def _hydrate_anonymous_page(self, page_items):
        """Annotate only the visitor's current page, never the full catalogue."""
        if not page_items:
            return []

        movie_ids = [movie.id for movie in page_items]
        ordering_case = Case(
            *[When(id=movie_id, then=position) for position, movie_id in enumerate(movie_ids)],
            output_field=IntegerField(),
        )
        return list(
            Movie.objects.filter(id__in=movie_ids)
            .with_display_rating()
            .with_my_rating(self.request.user)
            .with_in_my_list(self.request.user)
            .with_in_my_recommendations(self.request.user)
            .with_comment_stats()
            .with_following_rating_stats(self.request.user)
            .select_related("author", "author__profile")
            .annotate(general_rating=F("display_rating"))
            .order_by(ordering_case)
        )

    def list(self, request, *args, **kwargs):
        if request.user.is_authenticated and self._is_feed_profiling_enabled():
            self._profile_sql_query_count = 0

            def count_query(execute, sql, params, many, context):
                self._profile_sql_query_count += 1
                return execute(sql, params, many, context)

            with connection.execute_wrapper(count_query):
                response = self._list_impl(request, *args, **kwargs)
            self._record_profile_marker("sql_queries", self._profile_sql_query_count)
            self._log_feed_profile_summary()
            return response
        return self._list_impl(request, *args, **kwargs)

    def _list_impl(self, request, *args, **kwargs):
        if not request.user.is_authenticated:
            # Paginate the cheap public queryset first and run aggregates only
            # for the handful of rows that will actually be serialized.
            queryset = self.filter_queryset(self.get_queryset())
            page = self.paginate_queryset(queryset)
            if page is not None:
                page_items = self._hydrate_anonymous_page(list(page))
                serializer = self.get_serializer(page_items, many=True)
                return self.get_paginated_response(serializer.data)
            serializer = self.get_serializer(queryset, many=True)
            return Response(serializer.data)

        self._feed_profile_enabled = self._is_feed_profiling_enabled()
        if self._feed_profile_enabled:
            self._feed_profile_timings = {}
            total_start = perf_counter()

        cache_key = self._build_feed_cache_key()
        self._record_profile_marker("page_cache_key", cache_key)
        cached_payload = cache.get(cache_key)
        if cached_payload is not None:
            self._record_profile_marker("page_cache", "hit")
            if self._feed_profile_enabled:
                self._record_profile_timing("endpoint_total_seconds", perf_counter() - total_start)
            return Response(cached_payload)
        self._record_profile_marker("page_cache", "miss")

        # The daily pool already contains the expensive personalized ranking.
        # Paginate its lightweight IDs first; constructing a CASE expression
        # for all 10k candidates made PostgreSQL aggregate and order the entire
        # pool again on every scroll request.
        filter_start = perf_counter()
        self._build_pool_filtered_queryset(include_search_relevance=True)
        ordered_ids = getattr(self, "_filtered_rotated_ids", [])
        self._record_profile_timing("candidate_filter_seconds", perf_counter() - filter_start)
        self._record_profile_marker("filtered_candidates_count", len(ordered_ids))
        page = self.paginate_queryset(ordered_ids)
        if page is not None:
            page_fetch_start = perf_counter()
            page_ids = list(page)
            self._record_profile_timing("page_results_sql_seconds", perf_counter() - page_fetch_start)

            page_hydration_start = perf_counter()
            ordering_case = Case(
                *[When(id=movie_id, then=position) for position, movie_id in enumerate(page_ids)],
                output_field=IntegerField(),
            )
            page_items = list(
                Movie.objects.filter(id__in=page_ids)
                .with_display_rating()
                .annotate(general_rating=F("display_rating"))
                .with_in_my_list(request.user)
                .with_in_my_recommendations(request.user)
                .with_following_rating_stats(request.user)
                .select_related("author", "author__profile")
                .order_by(ordering_case)
            )
            self._hydrate_page_metrics(page_items)
            self._record_profile_timing("page_hydration_seconds", perf_counter() - page_hydration_start)

            serializer_start = perf_counter()
            serializer = self.get_serializer(page_items, many=True)
            serialized_data = serializer.data
            self._record_profile_timing("serializer_seconds", perf_counter() - serializer_start)

            response = self.get_paginated_response(serialized_data)
            cache.set(cache_key, response.data, timeout=self.FEED_PAGE_CACHE_TTL_SECONDS)
            if self._feed_profile_enabled:
                self._record_profile_timing("endpoint_total_seconds", perf_counter() - total_start)
            return response

        serializer_start = perf_counter()
        # FeedMoviesPagination is always configured, but retain a safe
        # non-paginated path for custom settings/tests.
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        serialized_data = serializer.data
        self._record_profile_timing("serializer_seconds", perf_counter() - serializer_start)
        response = Response(serialized_data)
        cache.set(cache_key, serialized_data, timeout=self.FEED_PAGE_CACHE_TTL_SECONDS)
        if self._feed_profile_enabled:
            self._record_profile_timing("endpoint_total_seconds", perf_counter() - total_start)
        return response


class WeeklyRecommendationsView(generics.ListAPIView):
    permission_classes = [permissions.AllowAny]
    serializer_class = WeeklyRecommendationItemSerializer
    pagination_class = None

    def get_queryset(self):
        window = get_previous_closed_week_window()
        snapshot = WeeklyRecommendationSnapshot.objects.filter(
            week_start=window.start_date,
            week_end=window.end_date,
        ).first()
        if snapshot is None:
            snapshot = refresh_weekly_recommendation_snapshot(reference_datetime=timezone.now())
            if snapshot.week_start != window.start_date or snapshot.week_end != window.end_date:
                snapshot = WeeklyRecommendationSnapshot.objects.filter(
                    week_start=window.start_date,
                    week_end=window.end_date,
                ).first()
            if snapshot is None:
                return WeeklyRecommendationItem.objects.none()

        items = snapshot.items.select_related("movie").order_by("position")
        week_start_at = timezone.make_aware(
            datetime.combine(snapshot.week_start, time.min),
            timezone.get_current_timezone(),
        )
        week_end_at = timezone.make_aware(
            datetime.combine(snapshot.week_end, time.min),
            timezone.get_current_timezone(),
        )
        display_rating_subquery = Movie.objects.with_display_rating().filter(
            pk=OuterRef("movie_id")
        ).values("display_rating")[:1]
        top_user_ratings = MovieRating.objects.filter(
            movie_id=OuterRef("movie_id"),
            created_at__gte=week_start_at,
            created_at__lt=week_end_at,
        ).annotate(
            followers_count=Count("user__followers", distinct=True),
        ).order_by(
            "-followers_count",
            "-created_at",
            "user_id",
        )

        queryset = items.annotate(
            general_rating=Subquery(display_rating_subquery, output_field=FloatField()),
            display_rating=Subquery(display_rating_subquery, output_field=FloatField()),
            top_user_id=Subquery(top_user_ratings.values("user_id")[:1]),
            top_user_username=Subquery(top_user_ratings.values("user__username")[:1]),
            top_user_avatar=Subquery(top_user_ratings.values("user__profile__avatar")[:1]),
            top_user_followers_count=Coalesce(
                Subquery(top_user_ratings.values("followers_count")[:1], output_field=IntegerField()),
                Value(0),
            ),
        )

        user = self.request.user
        if not user or not user.is_authenticated:
            return queryset.annotate(
                my_rating=Value(None, output_field=IntegerField()),
                following_avg_rating=Value(None, output_field=FloatField()),
                following_ratings_count=Value(0, output_field=IntegerField()),
            )

        followed_user_ids = Follow.objects.filter(
            follower_id=user.id,
        ).exclude(
            following_id=user.id,
        ).values("following_id")
        following_ratings = MovieRating.objects.filter(
            movie_id=OuterRef("movie_id"),
            user_id__in=followed_user_ids,
        ).values("movie_id")

        following_avg_subquery = following_ratings.annotate(
            avg_score=Avg("score"),
        ).values("avg_score")[:1]
        following_count_subquery = following_ratings.annotate(
            total=Count("id"),
        ).values("total")[:1]

        return queryset.annotate(
            my_rating=Subquery(
                MovieRating.objects.filter(movie_id=OuterRef("movie_id"), user_id=user.id).values("score")[:1]
            ),
            following_avg_rating=Subquery(following_avg_subquery, output_field=FloatField()),
            following_ratings_count=Coalesce(
                Subquery(following_count_subquery, output_field=IntegerField()),
                Value(0),
            ),
        )


class MovieRatingView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def put(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)
        serializer = MovieRatingSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        new_score = serializer.validated_data["score"]

        with transaction.atomic():
            # Lock the user to serialize first writes as well as score changes.
            User.objects.select_for_update().get(pk=request.user.pk)
            rating, created = MovieRating.objects.get_or_create(
                user=request.user, movie=movie, defaults={"score": new_score},
            )
            if not created and rating.score != new_score:
                rating.score = new_score
                rating.save(update_fields=["score", "updated_at"])

        return Response(
            {"movie": movie.id, "my_rating": rating.score, "created": created},
            status=status.HTTP_200_OK,
        )

    def delete(self, request, pk):
        movie = get_object_or_404(Movie, pk=pk)

        with transaction.atomic():
            User.objects.select_for_update().get(pk=request.user.pk)
            rating = MovieRating.objects.select_for_update().filter(user=request.user, movie=movie).first()
            if rating is None:
                return Response({"detail": "Rating not found."}, status=status.HTTP_404_NOT_FOUND)
            rating.delete()

        return Response(status=status.HTTP_204_NO_CONTENT)


class MeTasteProfileView(generics.RetrieveAPIView):
    permission_classes = [permissions.IsAuthenticated]
    serializer_class = UserTasteProfileInspectSerializer

    def get_object(self):
        return UserTasteProfile.objects.get_or_create(user=self.request.user)[0]

class CommentReactionView(APIView):
    permission_classes = [permissions.IsAuthenticated]

    def get_comment(self, pk):
        base_queryset = Comment.objects.select_related("author", "target_user", "movie")
        comment = get_object_or_404(filter_comments_visible_to_user(base_queryset, self.request.user), pk=pk)
        if not can_access_directed_comment_reactions(self.request.user, comment):
            raise PermissionDenied("You cannot react to this comment.")
        return comment

    def put(self, request, pk):
        comment = self.get_comment(pk)
        serializer = CommentReactionSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        reaction_type = serializer.validated_data["reaction"]

        CommentReaction.objects.update_or_create(
            comment=comment,
            user=request.user,
            defaults={"reaction_type": reaction_type},
        )
        if request.user.id != comment.author_id:
            notification_type = (
                UserNotification.TYPE_PRIVATE_COMMENT_REACTION
                if comment.visibility == Comment.VISIBILITY_MENTIONED
                else UserNotification.TYPE_PUBLIC_COMMENT_REACTION
            )
            target_tab = (
                UserNotification.TARGET_PRIVATE_INBOX
                if comment.visibility == Comment.VISIBILITY_MENTIONED
                else UserNotification.TARGET_ACTIVITY
            )
            UserNotification.objects.update_or_create(
                recipient=comment.author,
                actor=request.user,
                comment=comment,
                type=notification_type,
                defaults={
                    "movie": comment.movie,
                    "target_tab": target_tab,
                    "reaction_type": reaction_type,
                    "is_read": False,
                    "read_at": None,
                },
            )

        annotated_comment = annotate_comments_for_user(Comment.objects.filter(pk=comment.pk), request.user).get()
        return Response(
            {
                "comment_id": comment.id,
                "my_reaction": annotated_comment.my_reaction,
                "likes_count": annotated_comment.likes_count,
                "dislikes_count": annotated_comment.dislikes_count,
            },
            status=status.HTTP_200_OK,
        )

    def delete(self, request, pk):
        comment = self.get_comment(pk)
        CommentReaction.objects.filter(comment=comment, user=request.user).delete()
        annotated_comment = annotate_comments_for_user(Comment.objects.filter(pk=comment.pk), request.user).get()
        return Response(
            {
                "comment_id": comment.id,
                "my_reaction": None,
                "likes_count": annotated_comment.likes_count,
                "dislikes_count": annotated_comment.dislikes_count,
            },
            status=status.HTTP_200_OK,
        )

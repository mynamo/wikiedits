from django.urls import include, path

urlpatterns = [
    path("", include("leaderboard.urls")),
]

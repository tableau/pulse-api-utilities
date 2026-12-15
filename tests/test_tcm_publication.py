from __future__ import annotations

from typing import cast
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from app import publish_hyper_file
from conftest import OfflineSafety
from tcm_test_support import http_response


pytestmark = pytest.mark.backend


def test_real_publication_requests_overwrite_for_existing_datasource(offline: OfflineSafety) -> None:
    """Exercise the real publisher against a synthetic server requiring overwrite opt-in."""
    extract = offline.output / "synthetic.hyper"
    extract.write_bytes(b"synthetic extract bytes; not a native Hyper file")
    posts: list[requests.PreparedRequest] = []

    def dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Reject replacement without the REST overwrite flag, as Tableau does."""
        url = urlsplit(cast(str, request.url))
        if url.netloc != "tableau.invalid":
            return None
        if request.method == "GET" and url.path == "/api/3.19/sites/site/projects":
            return http_response(
                '<tsResponse xmlns="http://tableau.com/api">'
                '<projects><project id="project" name="Synthetic project"/></projects>'
                '</tsResponse>', raw=True,
            )
        if request.method == "POST" and url.path == "/api/3.19/sites/site/datasources":
            posts.append(request)
            if parse_qs(url.query).get("overwrite") != ["true"]:
                return http_response(
                    '<tsResponse xmlns="http://tableau.com/api"><error code="403007">'
                    '<summary>Forbidden</summary><detail>The datasource already exists and may not '
                    'be overwritten without the overwrite flag set to true.</detail>'
                    '</error></tsResponse>', status=403, raw=True,
                )
            return http_response(
                '<tsResponse xmlns="http://tableau.com/api">'
                '<datasource id="existing-datasource"/></tsResponse>', raw=True,
            )
        return None

    offline.dispatch = dispatch
    result = publish_hyper_file(
        "https://tableau.invalid", "site", "synthetic-auth", "Synthetic project",
        "TCM Activity - Subscription Events", str(extract),
    )
    assert result["success"] is True, result
    assert result["datasource_id"] == "existing-datasource"
    assert len(posts) == 1
    assert parse_qs(urlsplit(cast(str, posts[0].url)).query) == {"overwrite": ["true"]}
    assert posts[0].headers["X-Tableau-Auth"] == "synthetic-auth"
    body = cast(bytes, posts[0].body)
    assert b"TCM Activity - Subscription Events" in body
    assert b"<project id='project' />" in body
    assert extract.read_bytes() in body

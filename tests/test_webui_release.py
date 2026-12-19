"""Release checks must include the user-facing entry point and lazy-loaded UI."""

from io import BytesIO

import pytest

from deploy.ecs import verify_webui


@pytest.fixture
def release(tmp_path):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text('<script type="module" src="/assets/main.js"></script>')
    (tmp_path / "assets/main.js").write_bytes(b"main")
    (tmp_path / "assets/results.js").write_bytes(b"results")
    return tmp_path


def test_checks_entrypoint_and_lazy_chunks(release, monkeypatch):
    urls = []
    (release / 'verify.html').write_bytes(b'<script type="module" src="/verify/assets/mobile.js"></script>')
    (release / 'assets/mobile.js').write_bytes(b'mobile verification')

    def fetch(url, **kwargs):
        urls.append(url)
        resource = url.removeprefix("http://ecs:8791/") or "index.html"
        if resource == 'verify':
            resource = 'verify.html'
        resource = resource.removeprefix('verify/')
        return BytesIO((release / resource).read_bytes())

    monkeypatch.setattr(verify_webui, "urlopen", fetch)
    verify_webui.verify(release, "http://ecs:8791")
    assert "http://ecs:8791/assets/results.js" in urls
    assert 'http://ecs:8791/verify' in urls
    assert 'http://ecs:8791/verify/assets/mobile.js' in urls


@pytest.mark.parametrize("stale", ["index.html", "assets/results.js"])
def test_rejects_stale_frontend_even_with_healthy_api(release, monkeypatch, stale):
    def fetch(url, **kwargs):
        resource = url.removeprefix("http://ecs:8791/") or "index.html"
        return BytesIO(b"old" if resource == stale else (release / resource).read_bytes())

    monkeypatch.setattr(verify_webui, "urlopen", fetch)
    with pytest.raises(RuntimeError, match="differs from release"):
        verify_webui.verify(release, "http://ecs:8791")

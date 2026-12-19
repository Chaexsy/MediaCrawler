"""Verify the entry page and static assets, including lazy chunks, against release bytes."""

import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen


class Assets(HTMLParser):
    def __init__(self):
        super().__init__()
        self.paths = set()
        self.modules = set()

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag not in ('script', 'link'):
            return
        resource = fields.get('src' if tag == 'script' else 'href')
        if not resource:
            return
        uri = urlsplit(resource)
        if uri.netloc or uri.scheme:
            return
        path = uri.path.lstrip('/')
        if not path or '..' in Path(path).parts:
            raise ValueError('Invalid WebUI resource path')
        self.paths.add(path)
        if tag == 'script' and fields.get('type') == 'module':
            self.modules.add(path)


def verify(directory, origin):
    def check(path, endpoint):
        expected = (directory / path).read_bytes()
        with urlopen(origin.rstrip('/') + endpoint, timeout=5) as response:
            if not expected or response.read() != expected:
                raise RuntimeError(f'Deployed WebUI file differs from release: {path}')
        return expected

    page = check('index.html', '/')
    if (Path(directory) / 'verify.html').is_file():
        mobile = Assets()
        mobile.feed(check('verify.html', '/verify').decode('utf-8'))
        if not mobile.modules or any(not path.startswith('verify/assets/') for path in mobile.paths):
            raise RuntimeError('Mobile verification requires its own asset paths')
        for path in sorted(mobile.paths):
            check(path.removeprefix('verify/'), '/' + path)
    assets = Assets()
    assets.feed(page.decode('utf-8'))
    if not assets.modules:
        raise RuntimeError('Missing WebUI module script')
    # Lazy modules such as data management are not directly linked from index.html.
    paths = assets.paths | {
        path.relative_to(directory).as_posix()
        for path in (directory / 'assets').rglob('*')
        if path.is_file()
    }
    for path in sorted(paths):
        check(path, '/' + path)
    print(f'Verified WebUI entry page and {len(paths)} resources at {origin}')


if __name__ == '__main__':
    verify(Path(sys.argv[1]), sys.argv[2])

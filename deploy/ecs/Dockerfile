FROM ghcr.io/astral-sh/uv:0.11.8 AS uv-bin
FROM mcr.microsoft.com/playwright/python:v1.65.3-noble@sha256:480ed4660a817474a498c4d4f8cd58871a6d4354e57aa048d8ed53c3f2cc17f6 AS browser

FROM browser AS node-tools
ARG NODE_VERSION=22.22.0
RUN set -eu; \
    archive="node-v${NODE_VERSION}-linux-x64.tar.gz"; \
    cd /tmp; \
    curl -fsS --retry 3 "https://nodejs.org/dist/v${NODE_VERSION}/${archive}" -o "$archive"; \
    curl -fsS --retry 3 "https://nodejs.org/dist/v${NODE_VERSION}/SHASUMS256.txt" -o SHASUMS256.txt; \
    grep "  ${archive}$" SHASUMS256.txt | sha256sum -c -; \
    mkdir /opt/node; \
    tar -xzf "$archive" --strip-components=1 -C /opt/node; \
    rm "$archive" SHASUMS256.txt

FROM node-tools AS webui
ARG VITE_DEFAULT_SAVE_OPTION
ENV PATH="/opt/node/bin:${PATH}"
WORKDIR /src/webui
COPY webui/package.json webui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY webui/ ./
RUN npm run build

FROM browser AS runtime
ENV PATH="/opt/mediacrawler-venv/bin:/opt/node/bin:${PATH}" \
    UV_PROJECT_ENVIRONMENT=/opt/mediacrawler-venv \
    UV_PYTHON_INSTALL_DIR=/opt/mediacrawler-python \
    UV_NO_CACHE=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
COPY --from=uv-bin /uv /usr/local/bin/uv
COPY --from=node-tools /opt/node/bin/node /opt/node/bin/node
# Several platform adapters request the standard Google Chrome channel.
RUN set -eu; \
    curl -fsS --retry 3 https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb -o /tmp/google-chrome.deb; \
    sed -i 's@http://@https://@g' /etc/apt/sources.list.d/ubuntu.sources; \
    apt-get update; \
    apt-get install -y --no-install-recommends libgl1 xauth /tmp/google-chrome.deb; \
    rm -rf /var/lib/apt/lists/* /tmp/google-chrome.deb

RUN dpkg-query -W 'fonts-*' > /app-browser-fonts.txt
WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project --python 3.11
ENV UV_NO_SYNC=1 \
    UV_OFFLINE=1
COPY . .
RUN cp /app-browser-fonts.txt /app/browser-fonts.txt
COPY --from=webui /src/api/webui/ /app/api/webui/
RUN chmod -R a+rX /app && \
    install -d -o 1000 -g 1000 -m 700 /app/data /app/browser_data /app/temp_image /home/mediacrawler
ENV HOME=/home/mediacrawler
USER 1000:1000
EXPOSE 8080
CMD ["xvfb-run", "-a", "python", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8080"]

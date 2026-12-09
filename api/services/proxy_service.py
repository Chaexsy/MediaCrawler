"""Proxy inventory, connectivity checks and shard-scoped sticky leases."""

import asyncio
import os
from datetime import datetime, timedelta, timezone
from time import monotonic
from urllib.parse import quote, urlsplit

import httpx
from sqlalchemy import select
from database import task_models as m
from .secrets import encrypt_secret, decrypt_secret
from .task_store import public, uid, utcnow


def endpoint(pool_id, url, expires=None):
    parts = urlsplit(url)
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or not parts.port
        or parts.path not in ("", "/")
        or parts.query
        or parts.fragment
    ):
        raise ValueError("代理格式为 http(s)://[用户:密码@]主机:端口")
    display = parts.netloc.rsplit("@", 1)[-1]
    return m.CrawlerProxyEndpoint(
        endpoint_id=uid(),
        pool_id=pool_id,
        url_encrypted=encrypt_secret(url),
        display_url=f"{parts.scheme}://{display}",
        expires_at=expires,
    )


async def mark_health(db, row, ok, latency):
    row.last_checked_at, row.last_check_ok = utcnow(), ok
    row.failure_count = 0 if ok else row.failure_count + 1
    row.circuit_open_until = (
        None if ok else utcnow() + timedelta(seconds=min(900, 30 * row.failure_count))
    )
    row.last_error = None if ok else "代理连接检查失败"
    db.add(
        m.CrawlerProxyHealthCheck(
            endpoint_id=row.endpoint_id, ok=ok, latency_ms=latency, error=row.last_error
        )
    )


async def pools(repo, pool_id=None):
    async with repo.sessions() as db:
        query = select(m.CrawlerProxyPool)
        if pool_id:
            query = query.where(m.CrawlerProxyPool.pool_id == pool_id)
        result = []
        for row in await db.scalars(query):
            eps = (
                await db.scalars(
                    select(m.CrawlerProxyEndpoint).where(
                        m.CrawlerProxyEndpoint.pool_id == row.pool_id,
                        m.CrawlerProxyEndpoint.enabled.is_(True),
                    )
                )
            ).all()
            result.append(
                {
                    **public(row, {"config_json"}),
                    "endpoint_count": len(eps),
                    "healthy_endpoint_count": sum(
                        e.last_check_ok is True and (not e.expires_at or e.expires_at > utcnow())
                        for e in eps
                    ),
                }
            )
        return result


async def save_pool(repo, payload, pool_id=None):
    async with repo.write() as db:
        if pool_id:
            row = await db.get(m.CrawlerProxyPool, pool_id)
            if not row:
                raise KeyError(pool_id)
        else:
            row = m.CrawlerProxyPool(pool_id=uid(), name=payload.name, provider=payload.provider)
            db.add(row)
            await db.flush()
        if payload.name:
            row.name = payload.name
        if getattr(payload, "enabled", None) is not None:
            row.enabled = payload.enabled
        if payload.endpoints is not None:
            if row.provider != "static" and payload.endpoints:
                raise ValueError("供应商端点由 Worker 按需领取")
            for old in await db.scalars(
                select(m.CrawlerProxyEndpoint).where(m.CrawlerProxyEndpoint.pool_id == row.pool_id)
            ):
                old.enabled = False
            for entry in payload.endpoints:
                db.add(endpoint(row.pool_id, entry.url))
        pool_id = row.pool_id
    return (await pools(repo, pool_id))[0]


async def provision(repo, pool):
    if pool.provider == "static":
        return
    import logging

    logging.getLogger("httpx").setLevel(logging.WARNING)
    from proxy.proxy_ip_pool import IpProxyProvider

    # Credentials for contracted providers come from the worker's environment.
    with_credentials = {
        "kuaidaili": ("KDL_SECERT_ID", "kdl_secret_id"),
        "wandouhttp": ("WANDOU_APP_KEY", "wandou_app_key"),
    }
    if not any(os.getenv(k) for k in with_credentials[pool.provider]):
        raise ValueError("代理供应商凭据尚未配置")
    try:
        items = await asyncio.wait_for(IpProxyProvider[pool.provider].get_proxy(1), 20)
    except Exception:
        raise ValueError("代理供应商取址失败") from None
    async with repo.write() as db:
        for item in items:
            auth = f"{quote(item.user, safe='')}:{quote(item.password, safe='')}@" if item.user else ""
            scheme = item.protocol.rstrip(":/") or "http"
            expires = datetime.fromtimestamp(item.expired_time_ts, timezone.utc).replace(tzinfo=None)
            db.add(endpoint(pool.pool_id, f"{scheme}://{auth}{item.ip}:{item.port}", expires))


async def available(db, pid):
    return (
        await db.scalars(
            select(m.CrawlerProxyEndpoint)
            .where(
                m.CrawlerProxyEndpoint.pool_id == pid,
                m.CrawlerProxyEndpoint.enabled.is_(True),
                (m.CrawlerProxyEndpoint.expires_at.is_(None))
                | (m.CrawlerProxyEndpoint.expires_at > utcnow()),
                (m.CrawlerProxyEndpoint.circuit_open_until.is_(None))
                | (m.CrawlerProxyEndpoint.circuit_open_until <= utcnow()),
            )
            .order_by(m.CrawlerProxyEndpoint.failure_count, m.CrawlerProxyEndpoint.created_at)
        )
    ).all()


async def acquire(repo, token, pid):
    async with repo.sessions() as db:
        pool = await db.get(m.CrawlerProxyPool, pid)
        if not pool or not pool.enabled:
            raise ValueError("代理池已停用")
        need = not await available(db, pid)
    if need:
        await provision(repo, pool)
    async with repo.write() as db:
        shard = await db.scalar(
            select(m.CrawlerTaskShard).where(m.CrawlerTaskShard.lease_token == token)
        )
        if not shard:
            raise ValueError("分片租约已过期")
        eps = await available(db, pid)
        if not eps:
            raise ValueError("代理池没有可用端点")
        prev = await db.scalar(
            select(m.CrawlerProxyLease.endpoint_id)
            .where(
                m.CrawlerProxyLease.shard_id == shard.shard_id,
                m.CrawlerProxyLease.account_id == shard.account_id,
            )
            .order_by(m.CrawlerProxyLease.leased_at.desc())
            .limit(1)
        )
        chosen = next((e for e in eps if e.endpoint_id == prev), eps[0])
        if chosen.last_check_ok is False:
            chosen.last_check_ok = None
        lease = m.CrawlerProxyLease(
            lease_id=uid(),
            task_id=shard.task_id,
            shard_id=shard.shard_id,
            account_id=shard.account_id,
            endpoint_id=chosen.endpoint_id,
            expires_at=chosen.expires_at or utcnow() + timedelta(days=30),
        )
        db.add(lease)
        shard.proxy_lease_id = lease.lease_id
        (await db.get(m.CrawlerTask, shard.task_id)).current_proxy_lease_id = lease.lease_id
        return decrypt_secret(chosen.url_encrypted)


async def check_pool(repo, pid):
    async with repo.sessions() as db:
        pool = await db.get(m.CrawlerProxyPool, pid)
        if not pool:
            raise KeyError(pid)
        if not pool.enabled:
            raise ValueError("代理池已停用")
        need = not await available(db, pid)
    if need:
        await provision(repo, pool)
    async with repo.sessions() as db:
        eps = (
            await db.scalars(
                select(m.CrawlerProxyEndpoint).where(
                    m.CrawlerProxyEndpoint.pool_id == pid, m.CrawlerProxyEndpoint.enabled.is_(True)
                )
            )
        ).all()
    healthy = 0
    for ep in eps:
        ok = False
        start = monotonic()
        try:
            async with httpx.AsyncClient(
                proxy=decrypt_secret(ep.url_encrypted), timeout=4, trust_env=False
            ) as client:
                response = await client.get("https://example.com/")
                ok = response.is_success and (not ep.expires_at or ep.expires_at > utcnow())
        except httpx.HTTPError:
            pass
        async with repo.write() as db:
            await mark_health(
                db,
                await db.get(m.CrawlerProxyEndpoint, ep.endpoint_id),
                ok,
                int((monotonic() - start) * 1000),
            )
        healthy += int(ok)
    return {"tested": len(eps), "healthy": healthy, "pool_id": pid}

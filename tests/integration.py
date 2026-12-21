"""Run only in tests/compose.yml with its isolated temporary PostgreSQL cluster."""

import asyncio
from datetime import timedelta
import os
from secrets import token_hex
from uuid import UUID
import httpx
import jwt
import subprocess
import sys
from orchestra_api.main import create_app
from orchestra_api.security import now
from constraints import check_database


def bearer(token):
    return {"Authorization": "Bearer " + token}


def cookies(response):
    csrf = response.cookies["csrf"]
    return {
        "Cookie": f"csrf={csrf}; refresh={response.cookies['refresh']}",
        "X-CSRF-Token": csrf,
    }


async def main():
    app = create_app()
    assert app.state.settings.db_name == "orchestra_test"
    password = token_hex(24)
    admin = dict(email="Admin@example.org", password=password)
    for _ in range(2):
        subprocess.run(
            [sys.executable, "-m", "orchestra_api.bootstrap"],
            check=True,
            env=dict(os.environ, ADMIN_EMAIL=admin["email"], ADMIN_PASSWORD=password),
        )
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://localhost:8000/api/v1/",
            headers={"Origin": "http://localhost:5173"},
        ) as client,
        httpx.AsyncClient(base_url="http://api-internal:8000") as private,
    ):

        async def call(method, path, status=200, **kwargs):
            r = await client.request(method, path, **kwargs)
            assert r.status_code == status, (path, r.status_code, status)
            if status >= 400:
                assert r.headers["content-type"].startswith("application/problem+json")
                assert r.json()["request_id"] == r.headers["x-request-id"]
                assert password not in r.text
            return r

        async def login(data=admin):
            return await call("POST", "auth/login", json=data)

        await call(
            "POST",
            "auth/login",
            403,
            json=admin,
            headers={"Origin": "https://invalid.example"},
        )
        await call("POST", "auth/login", 401, json={**admin, "password": token_hex()})
        await call("GET", "auth/me", 401)
        await call("GET", "auth/me", 401, headers=bearer(token_hex()))
        first = await login()
        assert "HttpOnly" in first.headers.get_list("set-cookie")[0]
        old = cookies(first)
        await call("POST", "auth/refresh", 403)
        await call(
            "POST",
            "auth/refresh",
            403,
            headers={**old, "Origin": "https://invalid.example"},
        )
        rotated = await call("POST", "auth/refresh", headers=old)
        assert rotated.cookies["refresh"] != first.cookies["refresh"]
        await call("POST", "auth/refresh", 401, headers=old)
        await call(
            "GET", "auth/me", 401, headers=bearer(rotated.json()["access_token"])
        )
        race = cookies(await login())
        results = await asyncio.gather(
            *(client.post("auth/refresh", headers=race) for _ in range(2))
        )
        assert sorted(r.status_code for r in results) == [200, 401]
        winner = next(r for r in results if r.status_code == 200)
        await call("POST", "auth/refresh", 401, headers=cookies(winner))
        logout = await login()
        await call("POST", "auth/logout", 204, headers=cookies(logout))
        await call("POST", "auth/refresh", 401, headers=cookies(logout))
        auth = (await login()).json()
        token = auth["access_token"]
        headers = bearer(token)
        uid = auth["user"]["id"]
        assert auth["user"]["email"] == "admin@example.org"
        claims = jwt.decode(token, options={"verify_signature": False})
        claims["exp"] = 1
        await call(
            "GET",
            "auth/me",
            401,
            headers=bearer(
                jwt.encode(claims, os.environ["JWT_KEY"], algorithm="HS256")
            ),
        )
        await call("GET", "auth/me", headers=headers)
        await call(
            "PATCH", "users/" + uid, 409, headers=headers, json={"role": "OPERATOR"}
        )
        await call("PATCH", "users/" + uid, 422, headers=headers, json={"role": None})
        for role in ("OPERATOR", "DEVELOPER"):
            data = {"email": role + "@example.org", "password": token_hex(24)}
            body = {**data, "role": role, "display_name": role}
            user = (await call("POST", "users", 201, json=body, headers=headers)).json()
            path = "users/" + user["id"]
            await call("GET", path, headers=headers)
            await call(
                "POST",
                "users",
                409,
                json={**body, "email": data["email"].lower()},
                headers=headers,
            )
            member = bearer((await login(data)).json()["access_token"])
            await call("GET", "users", 403, headers=member)
            await call("GET", "auth/me", headers=member)
            await call(
                "PATCH",
                path,
                json={"password": token_hex(32)}
                if role == "OPERATOR"
                else {"is_active": False},
                headers=headers,
            )
            await call("GET", "auth/me", 401, headers=member)
            await call("POST", "auth/login", 401, json=data)
        page = (await call("GET", "users?limit=1", headers=headers)).json()
        assert "password" not in str(page)
        cursor = page["next_cursor"]
        assert (
            len(
                (
                    await call(
                        "GET", "users", headers=headers, params={"cursor": cursor}
                    )
                ).json()["items"]
            )
            == 2
        )
        await call(
            "GET",
            "users",
            400,
            headers=headers,
            params={"cursor": cursor, "active": True},
        )
        await call("GET", "users?cursor=invalid", 400, headers=headers)
        creds = "service-credentials"
        worker = dict(
            name="sample",
            principal_type="WORKER",
            scopes=["worker:claim"],
            allowed_namespaces=["demo"],
        )
        platform = dict(
            name="platform", principal_type="SERVICE", scopes=["credentials:introspect"]
        )
        await call(
            "POST",
            creds,
            403,
            json={**worker, "allowed_namespaces": ["builtin"]},
            headers=headers,
        )
        await call(
            "POST",
            creds,
            403,
            json={**worker, "scopes": platform["scopes"]},
            headers=headers,
        )
        service = (
            await call("POST", creds, 201, json=platform, headers=headers)
        ).json()
        target = (await call("POST", creds, 201, json=worker, headers=headers)).json()
        assert "token" not in (await call("GET", creds, headers=headers)).text
        url = "/internal/v1/credentials/introspect"
        assert (await client.post("http://localhost:8000" + url)).status_code == 404

        async def inspect(caller=service["token"], scope="worker:claim", status=200):
            r = await private.post(
                url,
                json={"token": target["token"], "required_scope": scope},
                headers=bearer(caller),
            )
            assert r.status_code == status and target["token"] not in r.text
            return r.json()

        await inspect(target["token"], status=403)
        await inspect(token, status=401)
        assert (await inspect())["allowed_namespaces"] == ["demo"]
        assert await inspect(scope="worker:register") == {"active": False}
        await call(
            "POST",
            creds + "/" + target["id"] + "/revoke",
            204,
            json={},
            headers=headers,
        )
        assert await inspect() == {"active": False}
        target = (
            await call(
                "POST",
                creds,
                201,
                json={
                    **worker,
                    "name": "short",
                    "expires_at": (now() + timedelta(seconds=1)).isoformat(),
                },
                headers=headers,
            )
        ).json()
        await asyncio.sleep(1.1)
        assert await inspect() == {"active": False}
        history = await call(
            "GET",
            "audit-logs",
            headers=headers,
            params={"from": (now() - timedelta(days=1)).isoformat(), "limit": 2},
        )
        assert history.json()["has_more"] and password not in history.text
        assert isinstance(history.json()["items"][0]["id"], str)
        from catalog_integration import catalog

        roles = {}
        for role in ("OPERATOR", "DEVELOPER"):
            user_data = {
                "email": "workflow" + role + "@example.org",
                "password": token_hex(24),
            }
            await call(
                "POST",
                "users",
                201,
                json={**user_data, "role": role, "display_name": role},
                headers=headers,
            )
            roles[role] = bearer((await login(user_data)).json()["access_token"])
        await catalog(client, call, headers, roles["OPERATOR"], roles["DEVELOPER"])
        # Two administrators simultaneously dropping privileges must leave one active.
        second = dict(email="second@example.org", password=token_hex(24))
        second_user = (
            await call(
                "POST",
                "users",
                201,
                headers=headers,
                json={**second, "role": "ADMIN", "display_name": "Second"},
            )
        ).json()
        second_auth = bearer((await login(second)).json()["access_token"])
        results = await asyncio.gather(
            client.patch("users/" + uid, headers=headers, json={"role": "OPERATOR"}),
            client.patch(
                "users/" + second_user["id"],
                headers=second_auth,
                json={"is_active": False},
            ),
        )
        assert sorted(r.status_code for r in results) == [200, 409]
        for _ in range(10):
            await call(
                "POST",
                "auth/login",
                401,
                json={"email": "absent@example.org", "password": password},
            )
        await call(
            "POST",
            "auth/login",
            429,
            json={"email": "absent@example.org", "password": password},
        )
        print("Identity and introspection passed")
        await check_database(UUID(claims["org_id"]), UUID(uid), UUID(target["id"]))
    await app.state.engine.dispose()


asyncio.run(main())

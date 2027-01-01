"""Opt-in round trip through real Manager, Loader, MySQL and local S3.

The caller provides a dedicated loopback MySQL database ending in `_test` and
three dedicated Garage buckets prefixed `ow-manager-e2e-`. No production
service or data is touched. Authorization and NATS are replaced by test
fakes; upload, callback, promotion, HTTP delivery and S3 I/O are real.
"""
from __future__ import annotations

import asyncio
import io
import json
import os
import socket
import sys
import tarfile
import tempfile
import time
import unittest
import urllib.parse
import uuid
import zipfile
from pathlib import Path
from unittest.mock import AsyncMock, patch


@unittest.skipUnless(os.environ.get("OW_MANAGER_LOADER_E2E") == "1", "requires isolated local services")
class ManagerLoaderRoundtrip(unittest.IsolatedAsyncioTestCase):
    async def test_real_manager_loader_and_distributor(self):
        import aiohttp
        import boto3
        import httpx
        import zstandard
        from aiohttp import web
        from fastapi import FastAPI
        from sqlalchemy import select
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

        db_url = os.environ["OW_DEDUP_TEST_DATABASE_URL"]
        db_name = os.environ["OW_DEDUP_TEST_DATABASE_NAME"]
        manager_db_url = os.environ["OW_MANAGER_UPLOAD_TEST_DATABASE_URL"]
        manager_db = urllib.parse.urlsplit(manager_db_url)
        parsed = urllib.parse.urlsplit(db_url)
        self.assertEqual(parsed.hostname, "127.0.0.1")
        self.assertEqual(parsed.path.lstrip("/"), db_name)
        self.assertTrue(db_name.startswith("ow_dedup_") and db_name.endswith("_test"))
        self.assertEqual(manager_db.hostname, "127.0.0.1")
        self.assertTrue(manager_db.path.lstrip("/").endswith("_test"))
        self.assertNotEqual(manager_db.path.lstrip("/"), db_name)
        self.assertIn(os.environ["AWS_ENDPOINT_URL"], {"http://127.0.0.1:3900","http://127.0.0.1:13900"})
        region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        buckets = [os.environ[k] for k in ("OW_E2E_MAIN_BUCKET", "OW_E2E_INCOMING_BUCKET", "OW_E2E_CACHE_BUCKET")]
        self.assertEqual(len(set(buckets)), 3)
        self.assertTrue(all(b.startswith("ow-manager-e2e-") for b in buckets))
        secret = "local-manager-loader-roundtrip-secret"
        os.environ.setdefault("LOG_FORMAT", "%(message)s")
        sys.path.insert(0, os.environ["OW_MANAGER_SRC"])
        from open_workshop_manager import settings, tools, mod_events
        from open_workshop_manager.sql_logic import sql_catalog as catalog
        from open_workshop_manager.uploads import api_uploads
        from open_workshop_manager.mods import versions

        engine = create_async_engine(manager_db_url)
        self.addAsyncCleanup(engine.dispose)
        storage_engine = create_async_engine(db_url.replace("mysql://", "mysql+aiomysql://", 1))
        self.addAsyncCleanup(storage_engine.dispose)
        async with engine.begin() as conn:
            await conn.run_sync(catalog.Base.metadata.create_all)
            from open_workshop_manager.sql_logic import sql_account
            await conn.run_sync(sql_account.Base.metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with sessions() as session:
            game = catalog.Game(name="e2e", type="test", mods_downloads=0, mods_count=0, source="local")
            session.add(game)
            await session.flush()
            mod = catalog.Mod(name="e2e", condition=1, public=0, source="local", downloads=0, game=game.id)
            session.add(mod)
            await session.flush()
            mod_id, game_id = mod.id, game.id
            await session.commit()

        def unused_port():
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                return sock.getsockname()[1]

        loader_port, distributor_port = unused_port(), unused_port()
        storage_root = Path(__file__).resolve().parents[4]
        def load_env(*names):
            result = {}
            for name in names:
                for line in (storage_root / "config" / name).read_text(encoding="utf-8-sig").splitlines():
                    if line and not line.startswith("#"):
                        key, value = line.split("=", 1)
                        result[key] = value
            return result

        with tempfile.TemporaryDirectory(prefix="ow-manager-loader-e2e-") as temp:
            root = Path(temp)
            source, staging = root / "source", root / "staging"
            source.mkdir(mode=0o700)
            staging.mkdir(mode=0o700)
            gc_context = None
            if os.environ.get("OW_E2E_TEST_GC") == "1":
                import nats
                nats_port = unused_port()
                broker = await asyncio.create_subprocess_exec(
                    os.environ["OW_DEDUP_TEST_NATS_BINARY"], "-a", "127.0.0.1", "-p", str(nats_port),
                    "-js", "-sd", str(root / "nats"), stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                )
                async def stop_broker():
                    if broker.returncode is None:
                        broker.terminate()
                        await broker.wait()
                self.addAsyncCleanup(stop_broker)
                nats_url = f"nats://127.0.0.1:{nats_port}"
                for attempt in range(100):
                    try:
                        nc = await nats.connect(nats_url, connect_timeout=.1, max_reconnect_attempts=0)
                        break
                    except (OSError, nats.errors.NoServersError):
                        await asyncio.sleep(.05)
                else:
                    self.fail("local NATS did not start")
                self.addAsyncCleanup(nc.close)
                gc_context = nc.jetstream()
                await gc_context.add_stream(name="OW_STORAGE_E2E", subjects=["ow.test.gc"])
            app = FastAPI()
            app.include_router(api_uploads.router)
            app.include_router(versions.router)
            manager = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://manager.test")
            self.addAsyncCleanup(manager.aclose)
            public = aiohttp.ClientSession()
            self.addAsyncCleanup(public.close)
            callback_responses = []
            internal_calls = []
            access_calls = []

            async def callback(request):
                response = await manager.post("/internal/storage/transfer-completions", content=await request.read(),
                                              headers={"Authorization": request.headers.get("Authorization", "")})
                callback_responses.append((response.status_code, response.headers.get("Retry-After"), time.monotonic()))
                return web.Response(status=response.status_code, body=response.content,
                                    headers={"Retry-After": response.headers["Retry-After"]} if "Retry-After" in response.headers else {})

            async def internal(request):
                internal_calls.append(request.path)
                target = f"http://127.0.0.1:{loader_port}/" + request.match_info["tail"]
                async with public.request(request.method, target, data=await request.read(),
                                          headers={"Authorization": request.headers.get("Authorization", ""), "Content-Type": request.headers.get("Content-Type", "application/octet-stream")}) as response:
                    return web.Response(status=response.status, body=await response.read(),
                                        headers={"Retry-After": response.headers.get("Retry-After", "1"),
                                                 "Content-Type": response.headers.get("Content-Type", "application/octet-stream")})

            async def resolve_file(request):
                access_calls.append(request.match_info["mod_id"])
                response = await manager.post(request.path, json=await request.json())
                return web.Response(status=response.status_code, body=response.content, content_type="application/json")

            async def access(request):
                access_calls.append(request.match_info["mod_id"])
                return web.json_response({
                    "download": {"value": True, "reason": "allowed", "reason_code": "test"},
                    "info": {"value": True, "reason": "allowed", "reason_code": "test"},
                })

            bridge = web.Application()
            bridge.router.add_post("/callback", callback)
            bridge.router.add_post("/private/{tail:.*}", internal)
            bridge.router.add_post("/mod/{mod_id}", access)
            bridge.router.add_post("/mods/{mod_id}/resolve-file", resolve_file)
            runner = web.AppRunner(bridge)
            await runner.setup()
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            self.addAsyncCleanup(runner.cleanup)
            bridge_port = site._server.sockets[0].getsockname()[1]
            public_url = f"http://127.0.0.1:{loader_port}"
            internal_url = f"http://127.0.0.1:{bridge_port}/private"
            loader_env = os.environ.copy()
            loader_env.update(load_env("common.env.example", "dedup-loader.env.example", "hot-queue.env.example"))
            loader_env.update({
                "RUST_LOG": "warn", "MAIN_DIR": str(root / "state"),
                "OW_DEDUP_SOCKET": str(root / "loader.sock"),
                "OW_DEDUP_SOURCE_ROOT": str(source), "OW_DEDUP_FILE_SOURCE_ROOT": str(source),
                "OW_DEDUP_STAGING_ROOT": str(staging), "OW_DEDUP_DATABASE_URL": db_url,
                "OW_DEDUP_DATABASE_NAME": db_name, "OW_DEDUP_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                "OW_DEDUP_S3_BUCKET": buckets[0], "OW_DEDUP_S3_REGION": region,
                "OW_DEDUP_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                "OW_DEDUP_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                "OW_DEDUP_DISK_RESERVE_BYTES": "0", "OW_DEDUP_STAGING_LIMIT_BYTES": "104857600",
                "OW_DEDUP_STAGING_TOTAL_BYTES": "104857600", "OW_DEDUP_INCOMING_LIMIT_BYTES": "10485760",
                "OW_DEDUP_MAX_SOURCE_BYTES": "10485760", "OW_DEDUP_MAX_UNPACKED_BYTES": "10485760",
                "OW_DEDUP_PACK_BYTES": "1048576", "OW_DEDUP_LAYOUT_CHECKPOINT_INTERVAL": "4", "OW_DEDUP_LAYOUT_MAX_CHECKPOINTS": "4096", "OW_DEDUP_LAYOUT_MAX_BYTES": "1048576", "OW_DEDUP_LAYOUT_MAX_RANGE_BYTES": "1048576", "OW_DEDUP_PACK_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_PACK_UPLOAD_MEMORY_BYTES": "5242880", "OW_DEDUP_RESOURCE_UPLOAD_CONCURRENCY": "2", "OW_DEDUP_RESOURCE_UPLOAD_MEMORY_BYTES": "33554432", "OW_DEDUP_READ_BYTES_PER_SECOND": "100000000",
                "OW_DEDUP_WORKER_RETRY_SECONDS": "1", "OW_DEDUP_WORKER_IDLE_SECONDS": "1",
                "OW_DEDUP_CALLBACK_POLL_SECONDS": "60", "OW_DEDUP_PUBLIC_ARCHIVE_UPLOADS": "1", "OW_DEDUP_GC_ENABLED": "0",
                "OW_DEDUP_PUBLIC_IMAGE_UPLOADS": "1", "OW_DEDUP_MANAGER_CALLBACKS": "1",
                "OW_HOT_PUBLIC_LISTEN": f"127.0.0.1:{loader_port}",
                "OW_HOT_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"], "OW_HOT_S3_BUCKET": buckets[1],
                "OW_HOT_S3_REGION": region, "OW_HOT_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                "OW_HOT_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                "OW_HOT_QUEUE_MAX_FILES": "3", "OW_HOT_QUEUE_MAX_BYTES": "10485760",
                "OW_HOT_S3_MAX_CONCURRENT_UPLOADS": "2",
                "OW_HOT_QUEUE_MAX_IMAGE_BYTES": "1048576", "OW_HOT_QUEUE_NOTIFY_INTERVAL_MS": "100",
                "OW_DEDUP_IMAGE_MAX_OUTPUT_BYTES": "2097152", "OW_DEDUP_IMAGE_MAX_PIXELS": "8388608",
                "MANAGER_TRANSFER_CALLBACK_URL": f"http://127.0.0.1:{bridge_port}/callback",
                "TRANSFER_JWT_SECRET": secret,
            })
            if gc_context is not None:
                loader_env.update({
                    "OW_DEDUP_GC_ENABLED": "1", "OW_DEDUP_GC_MANIFEST_READERS_PROTECTED": "1",
                    "OW_DEDUP_GC_BUCKET_UNVERSIONED": "1", "OW_DEDUP_GC_NATS_URL": nats_url,
                    "OW_DEDUP_GC_NATS_STREAM": "OW_STORAGE_E2E", "OW_DEDUP_GC_NATS_SUBJECT": "ow.test.gc",
                    "OW_DEDUP_GC_NATS_TIMEOUT_SECONDS": "2", "OW_DEDUP_GC_INTERVAL_SECONDS": "1",
                    "OW_DEDUP_GC_NOTIFY_BATCH_SIZE": "100", "OW_DEDUP_GC_SCAN_BATCH_SIZE": "100",
                })
            loader_log = (root / "loader.log").open("w+")
            self.addCleanup(loader_log.close)
            loader = await asyncio.create_subprocess_exec(os.environ["OW_E2E_LOADER_BIN"], "--dedup", env=loader_env,
                                                           stdout=loader_log, stderr=loader_log)
            async def stop(process):
                if process.returncode is None:
                    process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), 10)
                    except asyncio.TimeoutError:
                        process.kill()
                        await process.wait()
            self.addAsyncCleanup(stop, loader)

            async def wait_http(url, method="GET"):
                for _ in range(200):
                    if loader.returncode is not None:
                        loader_log.flush(); loader_log.seek(0)
                        self.fail("Loader exited: " + loader_log.read()[-4000:])
                    try:
                        async with public.request(method, url) as response:
                            if response.status == 200:
                                return
                    except aiohttp.ClientError:
                        pass
                    await asyncio.sleep(.1)
                self.fail("service did not start: " + url)

            await wait_http(public_url + "/transfer/prepare", "OPTIONS")
            async with storage_engine.begin() as conn:
                from sqlalchemy import text
                await conn.execute(text("UPDATE ow_dedup_control SET disk_paused=FALSE WHERE id=1"))
            patchers = [
                patch.object(catalog, "AsyncSessionLocal", sessions),
                patch.object(settings, "STORAGE_URL", public_url),
                patch.object(settings, "STORAGE_INTERNAL_URL", internal_url),
                patch.object(settings, "TRANSFER_JWT_SECRET", secret),
                patch.object(settings, "TRANSFER_JWT_TTL_SECONDS", 300),
                patch.object(settings, "STORAGE_TIMEOUT_SECONDS", 30),
                patch.object(settings, "STORAGE_DELETE_TIMEOUT_SECONDS", 30),
                patch.object(settings, "storage_callback_retry_seconds", return_value=1),
                patch.object(api_uploads, "_require_mod_access", AsyncMock()),
                patch.object(versions, "require_edit", AsyncMock()),
                patch.object(tools, "access_mods", AsyncMock()),
                patch.object(api_uploads, "_require_resource_owner_access", AsyncMock()),
                patch.object(mod_events, "_enabled", return_value=True),
            ]
            for item in patchers:
                item.start()
                self.addCleanup(item.stop)

            version = await manager.post(f"/mods/{mod_id}/versions",json={"name":"1.0", "request_id":"initial"})
            self.assertEqual(version.status_code,201,version.text)
            created = await manager.post("/uploads", json={"kind":"mod_archive", "owner_type":"mod",
                                                             "owner_id":mod_id, "mode":"create", "format":"zip",
                                                             "version_id":version.json()["id"], "filename":"test.zip", "request_id": "archive"})
            self.assertEqual(created.status_code, 201, created.text)
            upload = created.json()
            self.assertTrue(upload["transfer_url"].startswith(public_url + "/transfer/upload"))
            job_id = upload["id"]
            token = urllib.parse.parse_qs(urllib.parse.urlsplit(upload["transfer_url"]).query)["token"][0]
            source_bytes = b"real manager loader distributor integration\n" * 512
            archive = io.BytesIO()
            with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zipped:
                zipped.writestr("test/readme.txt", source_bytes)
            payload = archive.getvalue()
            headers = {"Authorization": "Bearer " + token}
            async with public.post(public_url + "/transfer/prepare", json={"size":len(payload)}, headers=headers) as response:
                self.assertEqual(response.status, 200, await response.text())
                self.assertEqual((await response.json())["status"], "ready")
            # Hold the GC cursor across ingest, promotion and final acknowledgement.
            # Even a single archive worker must keep processing during a blocked scan.
            gc_block = None
            if gc_context is not None:
                gc_block = await storage_engine.connect()
                self.addAsyncCleanup(gc_block.close)
                await gc_block.execute(text("SELECT id FROM ow_dedup_pack_gc_scan WHERE id=1 FOR UPDATE"))
                await asyncio.sleep(1.2)  # One full collector interval.
            async with public.ws_connect(upload["ws_url"].replace("http", "ws", 1)) as websocket:
                self.assertEqual((await websocket.receive_json())["status"], "ready")
                async with public.post(upload["transfer_url"], data=payload, headers=headers) as response:
                    self.assertEqual(response.status, 202, await response.text())
            for _ in range(300):
                async with sessions() as session:
                    job = await session.get(catalog.UploadJob, job_id)
                    mod = await session.get(catalog.Mod, mod_id)
                    if job.status == "completed":
                        self.assertNotEqual(mod.condition, 0)
                        build = await session.get(catalog.ModBuild, upload["build_id"])
                        self.assertEqual(build.status,"draft")
                        self.assertGreater(build.size_direct, 0)
                        self.assertGreater(build.size_torrent, 0)
                        self.assertLessEqual(build.size_torrent, build.size_direct)
                        self.assertEqual(build.size_unpacked, len(source_bytes))
                        file_ref = build.file_ref
                        published = await manager.post(f"/mods/{mod_id}/builds/{build.id}/publish",json={})
                        self.assertEqual(published.status_code,200,published.text)
                        break
                    self.assertNotEqual(job.status, "failed")
                await asyncio.sleep(.1)
            else:
                loader_log.flush(); loader_log.seek(0)
                self.fail("Manager did not finalize upload: " + loader_log.read()[-4000:])
            self.assertIn("/private/transfer/move", internal_calls)
            for _ in range(50):
                if callback_responses and callback_responses[-1][0] == 200:
                    break
                await asyncio.sleep(.02)
            self.assertTrue(callback_responses)
            for (status, delay, start), following in zip(callback_responses, callback_responses[1:]):
                self.assertEqual((status, delay), (202, "1"))
                self.assertGreaterEqual(following[2] - start, .95)
            self.assertEqual(callback_responses[-1][:2], (200, None))
            if gc_block is not None:
                await gc_block.close()
            async with sessions() as session:
                self.assertEqual((await session.get(catalog.Game, game_id)).mods_count, 1)
                outbox = (await session.execute(select(catalog.ModEventOutbox).where(catalog.ModEventOutbox.mod_id == mod_id))).scalars().all()
                self.assertEqual(len(outbox), 1)
                self.assertEqual(outbox[0].event_type, mod_events.MOD_EVENT_ADDED)

            resource_response = await manager.post("/uploads", json={
                "kind": "resource_image", "owner_type": "resource", "mode": "create",
                "resource_owner_type": "mods", "resource_owner_id": mod_id,
                "resource_type": "screenshot",
            })
            self.assertEqual(resource_response.status_code, 201, resource_response.text)
            resource_upload = resource_response.json()
            resource_id = resource_upload["resource_id"]
            gif_fixture = os.environ.get("OW_E2E_ANIMATED_GIF")
            source_image = Path(gif_fixture) if gif_fixture else storage_root / "tests" / "fixtures" / "webp-color-index.webp"
            image = source_image.read_bytes()
            image_token = urllib.parse.parse_qs(urllib.parse.urlsplit(resource_upload["transfer_url"]).query)["token"][0]
            image_headers = {"Authorization": "Bearer " + image_token}
            async with public.post(public_url + "/transfer/prepare", json={"size": len(image)}, headers=image_headers) as response:
                self.assertEqual(response.status, 200, await response.text())
                self.assertEqual((await response.json())["status"], "ready")
            async with public.post(resource_upload["transfer_url"], data=image, headers=image_headers) as response:
                self.assertEqual(response.status, 202, await response.text())
            for _ in range(300):
                async with sessions() as session:
                    image_job = await session.get(catalog.UploadJob, resource_upload["id"])
                    if image_job.status == "completed":
                        resource = await session.get(catalog.Resource, resource_id)
                        self.assertEqual(resource.url, f"local/mods/{mod_id}/{resource_id}.webp")
                        self.assertGreater(resource.size, 0)
                        break
                    self.assertNotEqual(image_job.status, "failed")
                await asyncio.sleep(.1)
            else:
                loader_log.flush(); loader_log.seek(0)
                self.fail("Manager did not finalize resource: " + loader_log.read()[-4000:])

            dist_env = os.environ.copy()
            dist_env.update(load_env("common.env.example", "distributor.env.example", "distributor-hot.env.example"))
            dist_env.update({
                "RUST_LOG": "warn", "MAIN_DIR": str(root / "distributor"),
                "OPEN_WORKSHOP_HOST": "127.0.0.1", "OPEN_WORKSHOP_PORT": str(distributor_port),
                "ACCESS_SERVICE_URL": f"http://127.0.0.1:{bridge_port}",
                "MANAGER_URL": f"http://127.0.0.1:{bridge_port}",
                "OW_DISTRIBUTOR_DEDUP_ENABLED": "1", "OW_DISTRIBUTOR_DATABASE_URL": db_url,
                "OW_DISTRIBUTOR_DATABASE_NAME": db_name, "OW_DISTRIBUTOR_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                "OW_DISTRIBUTOR_S3_BUCKET": buckets[0], "OW_DISTRIBUTOR_S3_REGION": region,
                "OW_DISTRIBUTOR_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                "OW_DISTRIBUTOR_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                "OW_DISTRIBUTOR_HOT_CACHE_ID": str(uuid.uuid4()),
                "OW_DISTRIBUTOR_HOT_DATABASE_URL": db_url, "OW_DISTRIBUTOR_HOT_DATABASE_NAME": db_name,
                "OW_DISTRIBUTOR_HOT_S3_ENDPOINT": os.environ["AWS_ENDPOINT_URL"],
                "OW_DISTRIBUTOR_HOT_S3_BUCKET": buckets[2], "OW_DISTRIBUTOR_HOT_S3_REGION": region,
                "OW_DISTRIBUTOR_HOT_S3_ACCESS_KEY": os.environ["AWS_ACCESS_KEY_ID"],
                "OW_DISTRIBUTOR_HOT_S3_SECRET_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                "OW_DISTRIBUTOR_HOT_MAX_BYTES": "10485760", "OW_DISTRIBUTOR_HOT_PACK_BYTES": "1048576",
                "OW_DISTRIBUTOR_HOT_PROMOTION_THRESHOLD": "2", "OW_DISTRIBUTOR_HOT_FLUSH_INTERVAL_SECONDS": "1",
                "OW_DISTRIBUTOR_SHARED_RANGE_IDLE_SECONDS":"1", "OW_DISTRIBUTOR_PREFETCH_ENABLED":"0",
                "OW_DISTRIBUTOR_HOT_S3_TIMEOUT_SECONDS": "10", "OW_DISTRIBUTOR_HOT_RECOVERY_GRACE_SECONDS": "30",
            })
            dist_log = (root / "distributor.log").open("w+")
            self.addCleanup(dist_log.close)
            distributor = await asyncio.create_subprocess_exec(os.environ["OW_E2E_DISTRIBUTOR_BIN"], env=dist_env,
                                                                stdout=dist_log, stderr=dist_log)
            self.addAsyncCleanup(stop, distributor)
            url = f"http://127.0.0.1:{distributor_port}"
            for _ in range(200):
                if distributor.returncode is not None:
                    dist_log.flush(); dist_log.seek(0)
                    self.fail("Distributor exited: " + dist_log.read()[-4000:])
                try:
                    async with public.get(url + "/healthz") as response:
                        if response.status == 200: break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(.1)
            else:
                self.fail("Distributor did not start")
            download_url = url + f"/download/archive/{file_ref}"
            async def download(headers=None):
                async with public.get(download_url, headers=headers) as response:
                    return response.status, await response.read()
            status, first = await download()
            self.assertEqual(status, 200)
            reader = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(first), read_across_frames=True)
            with tarfile.open(fileobj=reader, mode="r|") as tar:
                member = next(m for m in tar if m.name == "test/readme.txt")
                self.assertEqual(tar.extractfile(member).read(), source_bytes)
            self.assertEqual((await download())[1], first)
            status, sliced = await download({"Range": "bytes=0-127"})
            self.assertEqual(status, 206)
            self.assertEqual(sliced, first[:128])
            self.assertGreaterEqual(len(access_calls), 3)
            s3 = boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"], region_name=region)
            for attempt in range(150):
                response = await asyncio.to_thread(s3.list_objects_v2, Bucket=buckets[2])
                if response.get("KeyCount", 0): break
                if attempt % 5 == 0:
                    self.assertEqual((await download())[1], first)
                await asyncio.sleep(.1)
            else:
                dist_log.flush(); dist_log.seek(0)
                self.fail("hot cache did not publish a pack: " + dist_log.read()[-4000:])
            self.assertEqual((await download())[1], first)
            for attempt in range(100):
                async with storage_engine.connect() as conn:
                    hits = (await conn.execute(text("SELECT COALESCE(SUM(hit_count),0) FROM ow_hot_cache_packs WHERE state='live'"))).scalar_one()
                if hits: break
                if attempt % 15 == 14:
                    self.assertEqual((await download())[1], first)
                await asyncio.sleep(.1)
            self.assertGreater(hits, 0, "download did not use the hot pack")
            image_url = url + f"/download/resource/mods/{mod_id}/{resource_id}.webp"
            async with public.get(image_url, allow_redirects=False) as response:
                self.assertEqual(response.status, 307)
                signed_url = response.headers["Location"]
            async with public.get(signed_url) as response:
                self.assertEqual(response.status, 200)
                cold_image = await response.read()
            self.assertEqual(cold_image[:4], b"RIFF")
            self.assertEqual(cold_image[8:12], b"WEBP")
            if gif_fixture:
                self.assertIn(b"ANMF", cold_image)
                downloaded = root / "downloaded.webp"
                downloaded.write_bytes(cold_image)
                compare = await asyncio.create_subprocess_exec(
                    "anim_diff", str(source_image.resolve()), str(downloaded),
                    "-raw_comparison", "-max_diff", "0",
                )
                self.assertEqual(await compare.wait(), 0, "published animation differs from GIF")
            for _ in range(120):
                async with public.get(image_url, allow_redirects=False) as response:
                    if response.status == 200:
                        self.assertEqual(await response.read(), cold_image)
                        break
                    self.assertEqual(response.status, 307)
                await asyncio.sleep(.25)
            else:
                dist_log.flush(); dist_log.seek(0)
                self.fail("hot resource was not served from the cache: " + dist_log.read()[-4000:])
            if gc_context is not None:
                request_id = str(uuid.uuid4())
                async with storage_engine.connect() as conn:
                    pack_keys = (await conn.execute(text("SELECT s3_key FROM ow_dedup_packs WHERE state='committed'"))).scalars().all()
                self.assertTrue(pack_keys)
                delete = {"request_id": request_id, "type": "archive", "path": file_ref}
                with patch.object(settings, "TRANSFER_JWT_SECRET", secret):
                    headers = tools._storage_command_headers("delete", delete, 30)
                for _ in range(150):
                    async with public.post(public_url + "/transfer/delete", data=delete, headers=headers) as response:
                        if response.status == 200:
                            break
                        self.assertEqual(response.status, 202, await response.text())
                    await asyncio.sleep(.1)
                else:
                    self.fail("archive deletion did not finish")
                for _ in range(150):
                    async with storage_engine.connect() as conn:
                        remaining = (await conn.execute(text("SELECT COUNT(*) FROM ow_dedup_packs WHERE state='committed'"))).scalar_one()
                    if remaining == 0:
                        break
                    await asyncio.sleep(.1)
                else:
                    loader_log.flush(); loader_log.seek(0)
                    self.fail("Loader did not reclaim archive pack: " + loader_log.read()[-4000:])
                event = await gc_context.get_last_msg("OW_STORAGE_E2E", "ow.test.gc")
                self.assertTrue(json.loads(event.data)["chunk_digests"])
                for key in pack_keys:
                    objects = await asyncio.to_thread(s3.list_objects_v2, Bucket=buckets[0], Prefix=key.decode() if isinstance(key, bytes) else key)
                    self.assertEqual(objects.get("KeyCount", 0), 0)
            await stop(distributor)
            await stop(loader)


if __name__ == "__main__":
    unittest.main()

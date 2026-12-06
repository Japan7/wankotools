#!/usr/bin/env python
import asyncio
import datetime
import gzip
import json
import logging
import os
import re
import zlib
from concurrent.futures import ProcessPoolExecutor
from contextlib import suppress
from functools import lru_cache
from pathlib import Path
from types import TracebackType
from typing import Annotated, Any, Literal, TypedDict

import aiofiles
import aiojobs
import httpcore
import httpx
import minio
import pydantic
import tenacity
import typer

logger = logging.getLogger(__name__)


class KaraberusIncompleteDownloadError(RuntimeError):
    pass


download_backoff = tenacity.retry(
    wait=tenacity.wait_exponential(max=150),
    retry=tenacity.retry_if_exception_type((
        httpcore.ConnectTimeout,
        httpx.ConnectTimeout,
        httpcore.ReadTimeout,
        httpx.ReadTimeout,
        KaraberusIncompleteDownloadError,
    )),
)


@lru_cache
def _calculate_crc32(file: Path, _: float) -> int:
    sum = 0
    with file.open("rb") as fd:
        while buf := fd.read(1024 * 8):
            sum = zlib.crc32(buf, sum)

    return sum


async def calculate_crc32(file: Path, mtime: float) -> int:
    with ProcessPoolExecutor() as pool:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(pool, _calculate_crc32, file, mtime)


class KaraberusKara(pydantic.BaseModel):
    ID: int
    VideoUploaded: bool
    VideoModTime: datetime.datetime
    VideoSize: int
    VideoCRC32: int
    SubtitlesUploaded: bool
    SubtitlesModTime: datetime.datetime
    SubtitlesSize: int
    SubtitlesCRC32: int
    InstrumentalUploaded: bool
    InstrumentalModTime: datetime.datetime
    InstrumentalSize: int
    InstrumentalCRC32: int


class KaraberusKaraResponse(pydantic.BaseModel):
    kara: KaraberusKara


class KaraberusKarasResponse(pydantic.BaseModel):
    Karas: list[KaraberusKara]


class Font(pydantic.BaseModel):
    ID: int
    Name: str


class KaraberusFontsResponse(pydantic.BaseModel):
    Fonts: list[Font]


content_range_parser = re.compile(r"bytes (\d+)-(\d+)/(\d+)")


class KaraberusClient:
    def __init__(
        self,
        s3_client: minio.Minio,
        base_url: str,
        base_dir: Path,
        token: str,
    ):
        self.base_url = base_url.rstrip("/")
        headers = {"Authorization": f"Bearer {token}", "Range": "bytes=0-"}
        self.client = httpx.AsyncClient(headers=headers)
        self.base_dir = base_dir
        self.karas_base_dir = base_dir / "karas"
        self.fonts_base_dir = base_dir / "fonts"
        self.s3_client = s3_client
        self.init_base_dir()
        self.karas: dict[int, KaraberusKara] = {}
        self.fonts: dict[int, Font] = {}

    async def __aenter__(self):
        _ = await self.client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ):
        await self.client.__aexit__(exc_type, exc_value, traceback)

    def init_base_dir(self):
        self.karas_base_dir.mkdir(exist_ok=True, parents=True)
        self.fonts_base_dir.mkdir(exist_ok=True, parents=True)

        gitignore = self.base_dir / ".gitignore"
        if not gitignore.exists():
            _ = gitignore.write_text("*")

    def get_local_karas_ids(self) -> set[int]:
        return {
            int(file.stem)
            for file in self.karas_base_dir.iterdir()
            if file.stem.isdigit()
        }

    async def get_karas(self) -> list[KaraberusKara]:
        kara_endpoint = f"{self.base_url}/api/kara"

        resp = await self.client.get(kara_endpoint)
        _ = resp.raise_for_status()
        data = resp.content
        karas = KaraberusKarasResponse.model_validate_json(data)
        for kara in karas.Karas:
            self.karas[kara.ID] = kara

        karas_file = self.karas_base_dir / "karas.json.gz"
        _ = karas_file.write_bytes(gzip.compress(data))

        return karas.Karas

    async def get_tags(self):
        video_tags_endpoint = f"{self.base_url}/api/tags/video"
        resp = await self.client.get(video_tags_endpoint)
        _ = resp.raise_for_status()
        video_tags: list[dict[str, Any]] = resp.json()

        audio_tags_endpoint = f"{self.base_url}/api/tags/audio"
        resp = await self.client.get(audio_tags_endpoint)
        _ = resp.raise_for_status()
        audio_tags: list[dict[str, Any]] = resp.json()

        all_tags = video_tags + audio_tags

        tags_file = self.base_dir / "tags.json"
        _ = tags_file.write_text(json.dumps(all_tags))

        return all_tags

    async def get_media_types(self) -> list[dict[str, Any]]:
        media_types_endpoint = f"{self.base_url}/api/tags/media/types"
        resp = await self.client.get(media_types_endpoint)
        _ = resp.raise_for_status()

        media_types = resp.content

        media_types_file = self.base_dir / "media_types.json"
        _ = media_types_file.write_bytes(media_types)

        return json.loads(media_types)

    async def get_kara(self, kid: int) -> KaraberusKara:
        if kara := self.karas.get(kid):
            return kara

        kara_endpoint = f"{self.base_url}/api/kara/{kid}"

        resp = await self.client.get(kara_endpoint)
        _ = resp.raise_for_status()
        kara_resp = KaraberusKaraResponse.model_validate(resp.json())
        self.karas[kid] = kara_resp.kara
        return kara_resp.kara

    async def get_fonts(self) -> list[Font]:
        font_endpoint = f"{self.base_url}/api/font"
        resp = await self.client.get(font_endpoint)
        _ = resp.raise_for_status()
        fonts = KaraberusFontsResponse.model_validate(resp.json())
        return fonts.Fonts

    async def _download(self, filename: Path, resp: httpx.Response, ts: float | None):
        _ = resp.raise_for_status()
        logger.info(f"downloading {filename}")
        try:
            content_range_parsed = content_range_parser.match(
                resp.headers["Content-Range"]
            )
            if content_range_parsed is None:
                raise RuntimeError("no Content-Range header")
            expected = int(content_range_parsed.group(3))

            async with aiofiles.open(filename, "wb") as f:
                for data in resp.iter_bytes(1024 * 64):
                    _ = await f.write(data)

                written = await f.tell()
                if written != expected:
                    raise KaraberusIncompleteDownloadError(
                        f"downloaded {written} bytes when file is {expected} bytes"
                    )
        except Exception:
            await asyncio.to_thread(filename.unlink)
            raise

        if ts is not None:
            # add 1 second just in case
            os.utime(filename, (ts + 1, ts + 1))

    async def download_url(self, url: str, filename: Path, ts: float | None):
        resp = await self.client.get(url)
        await self._download(filename, resp, ts)

    @download_backoff
    async def download_file(
        self,
        ftype: Literal["video", "sub", "inst", "font"],
        id: int,
        filename: Path,
        ts: float | None,
    ):
        filename.parent.mkdir(parents=True, exist_ok=True)
        try:
            logger.info(f"downloading {filename}")
            _ = await asyncio.to_thread(
                self.s3_client.fget_object,
                "karaberus",
                f"{ftype}/{id}",
                str(filename),
            )

            if ts is not None:
                # add 1 second just in case
                os.utime(filename, (ts + 1, ts + 1))

        except BaseException as e:
            logger.exception(e)
            raise

    async def download(self, kid: int, check_crc32: bool = False) -> None:
        kara = await self.get_kara(kid)

        vid_filename = self.karas_base_dir / f"{kid}.mkv"
        vid_crc32 = 0
        try:
            vid_stat = await asyncio.to_thread(vid_filename.stat)
            vid_mtime = vid_stat.st_mtime
            vid_size = vid_stat.st_size
            if check_crc32:
                vid_crc32 = await calculate_crc32(vid_filename, vid_mtime)
        except FileNotFoundError:
            vid_mtime = 0
            vid_size = 0

        vid_ts = kara.VideoModTime.timestamp()
        if kara.VideoUploaded and (
            vid_ts > vid_mtime
            or vid_size != kara.VideoSize
            or (check_crc32 and vid_crc32 != kara.VideoCRC32)
        ):
            debugmsg = (
                f"downloading {kid} video: "
                f"{vid_ts=} {vid_mtime=} {vid_size=} {kara.VideoSize=}"
            )
            if check_crc32:
                debugmsg += f" {vid_crc32=} {kara.VideoCRC32=}"
            logger.debug(debugmsg)

            await self.download_file("video", kid, vid_filename, vid_ts)

        sub_filename = self.karas_base_dir / f"{kid}.ass"
        sub_crc32 = 0
        try:
            sub_stat = await asyncio.to_thread(sub_filename.stat)
            sub_mtime = sub_stat.st_mtime
            sub_size = sub_stat.st_size
            if check_crc32:
                sub_crc32 = await calculate_crc32(sub_filename, sub_mtime)
        except FileNotFoundError:
            sub_mtime = 0
            sub_size = 0

        sub_ts = kara.SubtitlesModTime.timestamp()
        if kara.SubtitlesUploaded and (
            sub_ts > sub_mtime
            or sub_size != kara.SubtitlesSize
            or (check_crc32 and sub_crc32 != kara.SubtitlesCRC32)
        ):
            debugmsg = (
                f"downloading {kid} subtitles: "
                f"{sub_ts=} {sub_mtime=} {sub_size=} {kara.SubtitlesSize=}"
            )
            if check_crc32:
                debugmsg += f" {sub_crc32=} {kara.SubtitlesCRC32=}"
            logger.debug(debugmsg)

            await self.download_file("sub", kid, sub_filename, sub_ts)

        inst_filename = self.karas_base_dir / f"{kid}.mka"
        inst_crc32 = 0
        try:
            inst_stat = await asyncio.to_thread(inst_filename.stat)
            inst_mtime = inst_stat.st_mtime
            inst_size = inst_stat.st_size
            if check_crc32:
                inst_crc32 = await calculate_crc32(inst_filename, inst_mtime)
        except FileNotFoundError:
            inst_mtime = 0
            inst_size = 0

        inst_ts = kara.InstrumentalModTime.timestamp()
        if kara.InstrumentalUploaded and (
            inst_ts > inst_mtime
            or inst_size != kara.InstrumentalSize
            or (check_crc32 and inst_crc32 != kara.InstrumentalCRC32)
        ):
            debugmsg = (
                f"downloading {kid} instrumental: "
                f"{inst_ts=} {inst_mtime=} {inst_size=} {kara.InstrumentalSize=}"
            )
            if check_crc32:
                debugmsg += f" {inst_crc32=} {kara.InstrumentalCRC32=}"
            logger.debug(debugmsg)

            await self.download_file("inst", kid, inst_filename, inst_ts)

    async def download_font(self, font: Font) -> None:
        font_filename = self.fonts_base_dir / f"{font.ID}.ttf"
        if font_filename.exists():
            return

        await self.download_file("font", font.ID, font_filename, None)


class DakaraSong(TypedDict):
    id: int
    filename: str


class DakaraPlaylistEntry(TypedDict):
    id: int
    song: DakaraSong


class DakaraPlaylistEntries(TypedDict):
    results: list[DakaraPlaylistEntry]


class DakaraClient:
    def __init__(self, base_url: str, token: str):
        headers = {"Authorization": f"Token {token}"}
        self.client = httpx.AsyncClient(headers=headers)
        self.base_url = base_url

    async def __aenter__(self):
        _ = await self.client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ):
        await self.client.__aexit__(exc_type, exc_value, traceback)

    @download_backoff
    async def get_playlist_entries(self) -> DakaraPlaylistEntries:
        url = f"{self.base_url}/api/playlist/queuing/"

        resp = await self.client.get(url)
        _ = resp.raise_for_status()
        data: DakaraPlaylistEntries = resp.json()
        return data


async def sync(
    base_url: str,
    token: str,
    s3_endpoint: str,
    s3_access_key: str,
    s3_secret_key: str,
    s3_secure: bool,
    s3_region: str,
    dest_dir: Path,
    parallel: int = 4,
    check_crc32: bool = False,
):
    s3_client = minio.Minio(
        endpoint=s3_endpoint,
        access_key=s3_access_key,
        secret_key=s3_secret_key,
        secure=s3_secure,
        region=s3_region,
    )

    async with (
        KaraberusClient(s3_client, base_url, dest_dir, token) as client,
        aiojobs.Scheduler(limit=parallel, wait_timeout=None) as sched,
    ):
        fonts = await client.get_fonts()
        for font in fonts:
            _ = await sched.spawn(client.download_font(font))

        karas = await client.get_karas()
        _ = await client.get_tags()
        _ = await client.get_media_types()

        local_karas = client.get_local_karas_ids()
        for kara in karas:
            with suppress(KeyError):
                local_karas.remove(kara.ID)
            _ = await sched.spawn(client.download(kara.ID, check_crc32=check_crc32))

        for kara_id in local_karas:
            for file in client.karas_base_dir.glob(f"{kara_id}*"):
                file.unlink()


async def watch(
    karaberus_base_url: str,
    karaberus_token: str,
    s3_endpoint: str,
    s3_access_key: str,
    s3_secret_key: str,
    s3_secure: bool,
    s3_region: str,
    dest_dir: Path,
    dakara_base_url: str,
    dakara_token: str,
    parallel: int = 4,
):
    s3_client = minio.Minio(
        endpoint=s3_endpoint,
        access_key=s3_access_key,
        secret_key=s3_secret_key,
        secure=s3_secure,
        region=s3_region,
    )

    async with (
        KaraberusClient(
            s3_client, karaberus_base_url, dest_dir, karaberus_token
        ) as client,
        DakaraClient(dakara_base_url, dakara_token) as dakara,
        aiojobs.Scheduler(limit=parallel) as sched,
    ):
        fonts = client.fonts.copy()
        for font in fonts.values():
            _ = await sched.spawn(client.download_font(font))

        while True:
            playlist = await dakara.get_playlist_entries()
            for entry in playlist["results"]:
                filename = entry["song"]["filename"]
                karaberus_id_str, *_ = filename.partition(".")
                karaberus_id = int(karaberus_id_str)
                _ = await sched.spawn(client.download(karaberus_id, check_crc32=True))

            await asyncio.sleep(10)


def main(
    base_url: str,
    token: str,
    s3_endpoint: str,
    s3_access_key: str,
    s3_secret_key: str,
    s3_secure: Annotated[bool, typer.Option("--s3-secure", "-s")] = False,
    s3_region: str = "garage",
    dest_dir: Annotated[
        Path | None, typer.Option("--directory", "-d", file_okay=False, dir_okay=True)
    ] = None,
    parallel: Annotated[int, typer.Option("--parallel", "-p")] = 4,
    check_crc32: Annotated[bool, typer.Option("--check-crc32", "-C")] = False,
):
    if dest_dir is None:
        dest_dir = Path(".")

    asyncio.run(
        sync(
            base_url,
            token,
            s3_endpoint,
            s3_access_key,
            s3_secret_key,
            s3_secure,
            s3_region,
            dest_dir,
            parallel,
            check_crc32,
        )
    )


def wankosync():
    typer.run(main)


if __name__ == "__main__":
    wankosync()

#!/usr/bin/env python3
"""
hls_cache_reader.py

Fetch the tail of an HLS stream and write raw MPEG-TS to stdout,
aligned to 188-byte packet boundaries. Follows live playlists indefinitely.

Usage:
    python hls_cache_reader.py <m3u8_url> [tail_segments]
    python hls_cache_reader.py http://host/index.m3u8 | ffmpeg -i pipe:0 -c copy out.ts
"""

import sys
import time
import threading
from datetime import datetime
import queue as _qmod
import urllib.request
import urllib.parse

TS_PACKET = 188
READ_SIZE  = TS_PACKET * 350   # ~64 KB, always a multiple of 188


def get(url):
    with urllib.request.urlopen(url) as r:
        return r.read()


def resolve(base, ref):
    return urllib.parse.urljoin(base, ref)


def parse_media_playlist(text, base_url):
    """Return (segments, target_duration, has_endlist)."""
    segments       = []
    target_dur     = 3
    has_endlist    = False

    for line in text.splitlines():
        line = line.strip()
        if line.startswith('#EXT-X-TARGETDURATION:'):
            target_dur = int(line.split(':', 1)[1])
        elif line == '#EXT-X-ENDLIST':
            has_endlist = True
        elif line and not line.startswith('#'):
            segments.append(resolve(base_url, line))

    return segments, target_dur, has_endlist


def resolve_media_playlist(m3u8_url):
    """If master playlist, follow first stream; return (media_url, playlist_text)."""
    text = get(m3u8_url).decode()
    if '#EXT-X-STREAM-INF' not in text:
        return m3u8_url, text

    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith('#'):
            url = resolve(m3u8_url, line)
            return url, get(url).decode()

    raise RuntimeError('master playlist contains no streams')


class TSWriter:
    """Buffer partial reads; only emit complete 188-byte TS packets to stdout."""

    def __init__(self):
        self._buf = bytearray()
        self._out = sys.stdout.buffer

    def write(self, data):
        self._buf.extend(data)
        n = (len(self._buf) // TS_PACKET) * TS_PACKET
        if n:
            self._out.write(self._buf[:n])
            self._out.flush()
            del self._buf[:n]

    def flush(self):
        if self._buf:
            self._out.write(bytes(self._buf))
            self._out.flush()
            self._buf.clear()


class BufferingWriter:
    """
    Producer/consumer buffer between the download thread and stdout.
    Downloads fill the queue at network speed; the writer thread drains it
    at playback speed. Surviving a wifi drop is just a matter of having
    enough data queued ahead of the consumer.
    """

    _STOP = object()

    def __init__(self, ts_writer):
        self._q  = _qmod.SimpleQueue()
        self._ts = ts_writer
        self._broken = False
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def _run(self):
        try:
            while True:
                item = self._q.get()
                if item is self._STOP:
                    break
                self._ts.write(item)
        except BrokenPipeError:
            self._broken = True
        finally:
            try:
                self._ts.flush()
            except BrokenPipeError:
                self._broken = True

    def put(self, data):
        if self._broken:
            raise BrokenPipeError('downstream closed')
        self._q.put(data)

    def close(self):
        self._q.put(self._STOP)
        self._t.join()


def download(url, buf):
    with urllib.request.urlopen(url) as r:
        while chunk := r.read(READ_SIZE):
            buf.put(chunk)


def log(msg):
    print(f'{datetime.now().strftime("%H:%M:%S.%f")[:-3]} {msg}', file=sys.stderr, flush=True)


def main():
    if len(sys.argv) < 2:
        print(f'usage: {sys.argv[0]} <m3u8_url> [tail=5]', file=sys.stderr)
        sys.exit(1)

    m3u8_url = sys.argv[1]
    tail      = int(sys.argv[2]) if len(sys.argv) > 2 else 5

    media_url, playlist_text = resolve_media_playlist(m3u8_url)
    buf  = BufferingWriter(TSWriter())
    seen = set()
    first = True

    while True:
        segments, target_dur, endlist = parse_media_playlist(playlist_text, media_url)

        if first:
            to_fetch = segments[-tail:]
            first = False
            # Log all initial URLs before any download so they appear
            # before ffplay/ffmpeg stdout floods the terminal.
            log(f'[init] {len(to_fetch)} tail segments')
            for url in to_fetch:
                log(f'[seg] {url}')
            for url in to_fetch:
                seen.add(url)
                download(url, buf)
            log('[init] tail done, following live')
        else:
            to_fetch = [s for s in segments if s not in seen]
            for url in to_fetch:
                seen.add(url)
                log(f'[seg] {url}')
                download(url, buf)

        if endlist:
            break

        if not to_fetch:
            # Caught up to live edge — wait before re-polling
            time.sleep(target_dur / 2)

        # New segments found → re-poll immediately; no sleep needed
        try:
            playlist_text = get(media_url).decode()
        except Exception as e:
            log(f'[warn] playlist refresh failed: {e}')
            time.sleep(1)

    buf.close()


if __name__ == '__main__':
    main()

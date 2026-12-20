"""Unit tests for Issue #51 frontend-backend completion contracts and modular frontend."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.gather.daemon as daemon_mod
from src.api.main import app

REPO_ROOT = Path(__file__).resolve().parent.parent
FRONTEND_DIR = REPO_ROOT / "frontend"
FRONTEND_JS_DIR = FRONTEND_DIR / "js"

client = TestClient(app, raise_server_exceptions=False)


def _run_node_module(script: str) -> str:
    node_bin = shutil.which("node")
    if not node_bin:
        pytest.skip("node runtime not available in test environment")
    res = subprocess.run(
        [node_bin, "--input-type=module", "-e", script],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"Node test failed (rc={res.returncode}):\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
    return res.stdout


# ---------------------------------------------------------------------------
# 1. Backend Gather Daemon & Status Contract Parity
# ---------------------------------------------------------------------------


def test_reduce_job_emits_final_renditions_matching_stitched_subset():
    published = []
    fake_redis = MagicMock()
    fake_redis.publish.side_effect = lambda channel, payload: published.append((channel, json.loads(payload)))

    stitched_subset = {
        "480p": ["out_chunk_000.ts", "out_chunk_001.ts"],
        "240p": ["out_chunk_000.ts", "out_chunk_001.ts"],
        "180p": ["out_chunk_000.ts", "out_chunk_001.ts"],
    }

    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value={"total_chunks": 2, "target_resolutions": ["480p", "240p", "180p"]}), \
         patch.object(daemon_mod, "get_job_summary", return_value={"recommended_chunk_sec": 4, "fps": 24.0}), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(3, stitched_subset)), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://splitstream/hls/job_480_ab12/master.m3u8"}), \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={}), \
         patch.object(daemon_mod, "record_job_profile"), \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        assert daemon_mod.reduce_job("job_480_ab12") is True

    assert len(published) == 1
    channel, payload = published[0]
    assert channel == "job_events:job_480_ab12"
    assert payload["event"] == "job_completed"
    assert payload["merged_renditions"] == 3
    assert payload["hls_master_url"] == "/api/v1/jobs/job_480_ab12/hls/master.m3u8"
    assert payload["hls_master_s3_url"] == "s3://splitstream/hls/job_480_ab12/master.m3u8"
    assert payload["final_renditions"] == [
        {
            "resolution": "480p",
            "url": "/api/v1/jobs/job_480_ab12/final/final_output_480p.mp4",
            "s3_key": "final/job_480_ab12/final_output_480p.mp4",
        },
        {
            "resolution": "240p",
            "url": "/api/v1/jobs/job_480_ab12/final/final_output_240p.mp4",
            "s3_key": "final/job_480_ab12/final_output_240p.mp4",
        },
        {
            "resolution": "180p",
            "url": "/api/v1/jobs/job_480_ab12/final/final_output_180p.mp4",
            "s3_key": "final/job_480_ab12/final_output_180p.mp4",
        },
    ]


def test_status_endpoint_and_ws_completed_share_identical_rendition_schema():
    published = []
    fake_redis = MagicMock()
    fake_redis.publish.side_effect = lambda ch, data: published.append(json.loads(data))

    stitched = {"720p": ["out_chunk_000.ts"], "480p": ["out_chunk_000.ts"]}
    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value={"total_chunks": 1}), \
         patch.object(daemon_mod, "get_job_summary", return_value={}), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(2, stitched)), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://splitstream/hls/job_99_abcd/master.m3u8"}), \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={}), \
         patch.object(daemon_mod, "record_job_profile"), \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        daemon_mod.reduce_job("job_99_abcd")

    ws_payload = published[-1]

    def fake_object_exists(s3_key, bucket_name=None):
        return s3_key in {
            "final/job_99_abcd/final_output_720p.mp4",
            "final/job_99_abcd/final_output_480p.mp4",
        }

    with patch("src.api.routes.jobs.get_redis_client", return_value=MagicMock()), \
         patch("src.api.routes.jobs.get_job_progress", return_value={"status": "completed", "total_chunks": 1, "completed_chunks": 1, "progress_percent": 100.0}), \
         patch("src.api.routes.jobs.get_all_chunk_timings", return_value={}), \
         patch("src.api.routes.jobs.get_job_summary", return_value={"status": "completed"}), \
         patch("src.api.routes.jobs.object_exists", side_effect=fake_object_exists):
        resp = client.get("/api/v1/jobs/job_99_abcd/status")

    assert resp.status_code == 200
    status_payload = resp.json()
    assert status_payload["hls_master_url"] == ws_payload["hls_master_url"]
    assert status_payload["final_renditions"] == ws_payload["final_renditions"]


# ---------------------------------------------------------------------------
# 2. Static Frontend Modularity & S3 Trigger Contract
# ---------------------------------------------------------------------------


def test_index_html_uses_es_modules_and_removes_invalid_s3_default():
    resp = client.get("/")
    assert resp.status_code == 200
    assert '<script type="module" src="/static/app.js"></script>' in resp.text
    assert 'value="storage/raw/input.mp4"' not in resp.text


def test_all_frontend_es_modules_are_served_by_gateway():
    expected_modules = [
        "/static/app.js",
        "/static/js/api.js",
        "/static/js/auth.js",
        "/static/js/config.js",
        "/static/js/contracts.js",
        "/static/js/dom.js",
        "/static/js/ingestion.js",
        "/static/js/jobTracker.js",
        "/static/js/logger.js",
        "/static/js/player.js",
        "/static/js/probe.js",
        "/static/js/state.js",
        "/static/js/telemetry.js",
    ]
    for path in expected_modules:
        resp = client.get(path)
        assert resp.status_code == 200, f"Expected 200 for {path}, got {resp.status_code}"
        assert len(resp.text.strip()) > 0


def test_trigger_s3_accepts_extracted_raw_key_and_rejects_local_path():
    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "premium"}), \
         patch("src.api.routes.jobs._run_scatter_background") as mock_scatter:
        ok = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_1791407859_198ed0d9",
                "s3_key": "raw/job_1791407859_198ed0d9/original_input.mp4",
                "user_email": "alice@example.com",
            },
        )
        assert ok.status_code == 200
        assert ok.json()["job_id"] == "job_1791407859_198ed0d9"
        assert mock_scatter.called

        bad = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_1791407859_198ed0d9",
                "s3_key": "storage/raw/input.mp4",
                "user_email": "alice@example.com",
            },
        )
        assert bad.status_code == 400


# ---------------------------------------------------------------------------
# 3. Direct JS Module Verification (Node.js ESM execution)
# ---------------------------------------------------------------------------


def test_all_frontend_js_files_pass_syntax_check():
    node_bin = shutil.which("node")
    if not node_bin:
        pytest.skip("node runtime not available in test environment")

    js_files = [FRONTEND_DIR / "app.js", *sorted(FRONTEND_JS_DIR.glob("*.js"))]
    assert len(js_files) >= 12
    for js_file in js_files:
        res = subprocess.run([node_bin, "--check", str(js_file)], capture_output=True, text=True, check=False)
        assert res.returncode == 0, f"Syntax error in {js_file}: {res.stderr}"


def test_js_contracts_normalize_renditions_chunk_indices_and_s3_keys():
    script = """
import assert from "node:assert/strict";
import {
  normalizeFinalRenditions,
  parseChunkIndex,
  parseS3RawKey,
  resolveHlsMasterUrl,
} from "./frontend/js/contracts.js";

// 1. normalizeFinalRenditions with object entries from /status and WS job_completed
const objRenditions = normalizeFinalRenditions(
  [
    {
      resolution: "720p",
      url: "/api/v1/jobs/job_1_ab/final/final_output_720p.mp4",
      s3_key: "final/job_1_ab/final_output_720p.mp4",
    },
    {
      resolution: "480p",
      url: "/api/v1/jobs/job_1_ab/final/final_output_480p.mp4",
      s3_key: "final/job_1_ab/final_output_480p.mp4",
    },
  ],
  "job_1_ab"
);
assert.deepEqual(objRenditions, [
  {
    resolution: "720p",
    url: "/api/v1/jobs/job_1_ab/final/final_output_720p.mp4",
    filename: "final_output_720p.mp4",
    s3Key: "final/job_1_ab/final_output_720p.mp4",
  },
  {
    resolution: "480p",
    url: "/api/v1/jobs/job_1_ab/final/final_output_480p.mp4",
    filename: "final_output_480p.mp4",
    s3Key: "final/job_1_ab/final_output_480p.mp4",
  },
]);

// 2. normalizeFinalRenditions with strings, duplicates, and malformed entries
const mixed = normalizeFinalRenditions(
  ["480p", { resolution: "480p" }, null, {}, "", { resolution: "240p" }],
  "job_2_cd"
);
assert.equal(mixed.length, 2);
assert.equal(mixed[0].resolution, "480p");
assert.equal(mixed[0].url, "/api/v1/jobs/job_2_cd/final/final_output_480p.mp4");
assert.equal(mixed[1].resolution, "240p");
assert.ok(!JSON.stringify(mixed).includes("[object Object]"));

// 3. Fallback when rawRenditions is missing/empty
const fallback = normalizeFinalRenditions([], "job_3_ef", ["480p", "180p"]);
assert.deepEqual(
  fallback.map((r) => r.resolution),
  ["480p", "180p"]
);

// 4. resolveHlsMasterUrl ignores s3:// URIs and keeps gateway URLs
assert.equal(
  resolveHlsMasterUrl({ hls_master_url: "s3://splitstream/hls/job_1_ab/master.m3u8" }, "job_1_ab"),
  "/api/v1/jobs/job_1_ab/hls/master.m3u8"
);
assert.equal(
  resolveHlsMasterUrl({ hls_master_url: "/api/v1/jobs/job_1_ab/hls/master.m3u8" }, "job_1_ab"),
  "/api/v1/jobs/job_1_ab/hls/master.m3u8"
);

// 5. parseChunkIndex safely parses Redis "chunk_N" keys and never returns NaN
assert.equal(parseChunkIndex("chunk_0"), 0);
assert.equal(parseChunkIndex("chunk_41"), 41);
assert.equal(parseChunkIndex("CHUNK_7"), 7);
assert.equal(parseChunkIndex("12"), 12);
assert.equal(parseChunkIndex(0), 0);
assert.equal(parseChunkIndex(5), 5);
for (const bad of ["bad", "-1", "", "chunk_", null, undefined, NaN, {}]) {
  assert.equal(parseChunkIndex(bad), null);
}

// 6. parseS3RawKey validates raw/{job_id}/... and rejects mismatched/local keys
const goodS3 = parseS3RawKey("raw/job_1791407859_198ed0d9/original_input.mp4");
assert.equal(goodS3.valid, true);
assert.equal(goodS3.jobId, "job_1791407859_198ed0d9");
assert.equal(goodS3.s3Key, "raw/job_1791407859_198ed0d9/original_input.mp4");

for (const badKey of [
  "",
  "storage/raw/input.mp4",
  "raw/job_1791407859_198ed0d9/",
  "raw/job_1791407859_198ed0d9/../other.mp4",
  "raw\\\\job_1791407859_198ed0d9\\\\input.mp4",
  "raw/invalid_id/input.mp4",
]) {
  const res = parseS3RawKey(badKey);
  assert.equal(res.valid, false, `Expected invalid for ${badKey}`);
  assert.equal(res.jobId, null);
}
"""
    _run_node_module(script)


def test_js_snapshot_tiles_and_completed_player_links_end_to_end():
    script = """
import assert from "node:assert/strict";
import { createInitialState } from "./frontend/js/state.js";
import { createPlayerController } from "./frontend/js/player.js";
import { createJobTracker } from "./frontend/js/jobTracker.js";

class FakeClassList {
  constructor(initial = []) { this.set = new Set(initial); }
  add(...names) { names.forEach((n) => this.set.add(n)); }
  remove(...names) { names.forEach((n) => this.set.delete(n)); }
  toggle(name, force) {
    if (force === undefined) {
      if (this.set.has(name)) this.set.delete(name); else this.set.add(name);
    } else if (force) this.set.add(name);
    else this.set.delete(name);
  }
  contains(name) { return this.set.has(name); }
}

class FakeElement {
  constructor(tag = "div") {
    this.tagName = tag.toUpperCase();
    this.id = "";
    this.className = "";
    this.classList = new FakeClassList();
    this.style = {};
    this.children = [];
    this.attrs = {};
    this._innerHTML = "";
    this.textContent = "";
    this.href = "";
    this.download = "";
    this._parts = {
      ".chunk-state-pill": { textContent: "" },
      ".chunk-worker-label": { textContent: "" },
      ".chunk-metric-line": { textContent: "" },
    };
  }
  set innerHTML(val) {
    this._innerHTML = val;
    this.children = [];
  }
  get innerHTML() { return this._innerHTML; }
  appendChild(child) {
    this.children.push(child);
    if (child.id) globalThis.__domById.set(child.id, child);
    return child;
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  querySelector(sel) { return this._parts[sel] || null; }
  querySelectorAll(sel) {
    if (sel === ".stream-source-btn") {
      return this.children.filter((c) => c.className.includes("stream-source-btn"));
    }
    return [];
  }
  scrollIntoView() {}
}

globalThis.__domById = new Map();
globalThis.document = {
  createElement: (tag) => new FakeElement(tag),
  getElementById: (id) => {
    assert.ok(!String(id).includes("NaN"), `Unexpected NaN element lookup: ${id}`);
    return globalThis.__domById.get(id) || null;
  },
};
const playerSources = [];
globalThis.window = {
  location: { protocol: "http:", host: "localhost:8000" },
  videojs: () => ({
    on: () => {},
    src: (s) => playerSources.push(s),
    load: () => {},
    play: () => Promise.resolve(),
  }),
};

const state = createInitialState();
state.jobId = "job_51_deadbeef";
state.isProcessing = true;

const el = {
  activeJobIndicator: new FakeElement(),
  headerJobIdText: new FakeElement(),
  jobOverviewCard: new FakeElement(),
  dispJobId: new FakeElement(),
  dispSlaTier: new FakeElement(),
  dispProcessingMode: new FakeElement(),
  dispChunkSec: new FakeElement(),
  dispProgressPct: new FakeElement(),
  jobStatusText: new FakeElement(),
  jobChunksText: new FakeElement(),
  jobProgressBar: new FakeElement(),
  chunkMatrixContainer: new FakeElement(),
  playerCard: new FakeElement(),
  streamSourceGroup: new FakeElement(),
  downloadRenditionGroup: new FakeElement(),
};

const logs = [];
const logger = { logMessage: (tag, msg) => logs.push({ tag, msg }) };
const playerController = createPlayerController({ el, state, logger });
const jobTracker = createJobTracker({
  el,
  state,
  logger,
  playerController,
  onLoadingChange: () => {},
});

// 1. Late-join initial_snapshot with Redis "chunk_0" and "chunk_2" keys
jobTracker.handleIncomingEvent({
  event: "initial_snapshot",
  job_id: "job_51_deadbeef",
  progress: {
    total_chunks: 3,
    completed_chunks: 2,
    progress_percent: 66.7,
    recommended_chunk_sec: 4,
    status: "processing",
  },
  timings: {
    chunk_0: { worker: "SPOT-1", duration: 1.5 },
    chunk_2: { worker: "ONDEMAND-1", duration: 2.1 },
  },
});

assert.equal(globalThis.__domById.get("chunkTile_0").className, "chunk-tile state-complete");
assert.equal(globalThis.__domById.get("chunkTile_1").className, "chunk-tile state-queued");
assert.equal(globalThis.__domById.get("chunkTile_2").className, "chunk-tile state-complete");
assert.equal(el.dispChunkSec.textContent, "4s chunks");

// 2. Completion event with object-shaped final_renditions (480p subset only)
jobTracker.handleIncomingEvent({
  event: "job_completed",
  job_id: "job_51_deadbeef",
  hls_master_url: "/api/v1/jobs/job_51_deadbeef/hls/master.m3u8",
  final_renditions: [
    {
      resolution: "480p",
      url: "/api/v1/jobs/job_51_deadbeef/final/final_output_480p.mp4",
      s3_key: "final/job_51_deadbeef/final_output_480p.mp4",
    },
    {
      resolution: "240p",
      url: "/api/v1/jobs/job_51_deadbeef/final/final_output_240p.mp4",
      s3_key: "final/job_51_deadbeef/final_output_240p.mp4",
    },
  ],
});

const mp4Btns = el.streamSourceGroup.children;
assert.equal(mp4Btns.length, 2);
assert.equal(mp4Btns[0].textContent, "480p MP4");
assert.equal(mp4Btns[0].getAttribute("data-url"), "/api/v1/jobs/job_51_deadbeef/final/final_output_480p.mp4");
assert.equal(mp4Btns[1].textContent, "240p MP4");

const dlLinks = el.downloadRenditionGroup.children;
assert.equal(dlLinks.length, 2);
assert.equal(dlLinks[0].href, "/api/v1/jobs/job_51_deadbeef/final/final_output_480p.mp4");
assert.equal(dlLinks[0].download, "final_output_480p.mp4");
assert.ok(dlLinks[0].innerHTML.includes("480p MP4"));
assert.ok(!dlLinks[0].innerHTML.includes("[object Object]"));

// Verify HLS source loaded is the HTTP gateway URL
assert.equal(playerSources[0].src, "/api/v1/jobs/job_51_deadbeef/hls/master.m3u8");
"""
    _run_node_module(script)

"""Unit tests verifying get_job_summary() selects real codec and BPPF metadata (#14)."""

import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.core.database as db_mod


def test_get_job_summary_selects_codec_and_bits_per_pixel_frame():
    expected_row = {
        "job_id": "job_1",
        "status": "completed",
        "resolution": "3840x2160",
        "codec": "hevc",
        "bits_per_pixel_frame": 0.145,
        "recommended_chunk_sec": 4,
    }
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = expected_row
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch.object(db_mod, "get_db_connection", return_value=mock_conn):
        result = db_mod.get_job_summary("job_1")

    assert result == expected_row
    sql, params = mock_cur.execute.call_args.args
    assert "m.codec" in sql
    assert "m.bits_per_pixel_frame" in sql
    assert params == ("job_1",)

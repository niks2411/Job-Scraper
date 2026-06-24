"""Tests for the LinkedIn jobs stateful cursor mechanism."""

import json
import os
from unittest.mock import patch

from platform_analytics.defs.opportunity.linkedin.raw_assets import (
    SEARCH_ROLES,
    linkedin_search_config,
)


def test_cursor_empty_state(tmp_path):
    """If state.json doesn't exist, the cursor should start with the first role."""
    state_file = tmp_path / "state.json"

    # Mock os.path.exists to return False and point dirname to tmp_path
    with patch("os.path.exists", return_value=False), patch(
        "platform_analytics.defs.opportunity.linkedin.raw_assets.os.path.dirname",
        return_value=str(tmp_path),
    ):
        configs = linkedin_search_config()
        assert len(configs) == 1
        assert configs[0].keyword == SEARCH_ROLES[0]

        # Verify it wrote the state file correctly
        assert state_file.exists()
        with open(state_file, "r") as f:
            state = json.load(f)
            assert state["last_role"] == SEARCH_ROLES[0]


def test_cursor_advances(tmp_path):
    """If state.json has the first role, the cursor should advance to the second."""
    state_file = tmp_path / "state.json"
    with open(state_file, "w") as f:
        json.dump({"last_role": SEARCH_ROLES[0]}, f)

    # Mock os.path.exists to return True for state.json, and dirname to tmp_path
    with patch("os.path.exists", return_value=True), patch(
        "platform_analytics.defs.opportunity.linkedin.raw_assets.os.path.dirname",
        return_value=str(tmp_path),
    ):
        configs = linkedin_search_config()
        assert len(configs) == 1
        assert configs[0].keyword == SEARCH_ROLES[1]

        # Verify it wrote the advanced state file
        with open(state_file, "r") as f:
            state = json.load(f)
            assert state["last_role"] == SEARCH_ROLES[1]


def test_cursor_wraps_around(tmp_path):
    """If state.json has the last role, the cursor should wrap around to the first."""
    state_file = tmp_path / "state.json"
    last_role = SEARCH_ROLES[-1]
    with open(state_file, "w") as f:
        json.dump({"last_role": last_role}, f)

    # Mock os.path.exists to return True for state.json, and dirname to tmp_path
    with patch("os.path.exists", return_value=True), patch(
        "platform_analytics.defs.opportunity.linkedin.raw_assets.os.path.dirname",
        return_value=str(tmp_path),
    ):
        configs = linkedin_search_config()
        assert len(configs) == 1
        assert configs[0].keyword == SEARCH_ROLES[0]

        # Verify it wrapped around and wrote state
        with open(state_file, "r") as f:
            state = json.load(f)
            assert state["last_role"] == SEARCH_ROLES[0]

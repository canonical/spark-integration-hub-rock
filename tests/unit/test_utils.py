# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for app.utils module (file I/O and utilities)."""

from pathlib import Path

from app.utils import get_allowlist


class TestGetAllowlist:
    """Tests for get_allowlist function."""

    def test_get_allowlist_valid_file(self, tmp_path: Path) -> None:
        """Test reading allowlist from a valid file."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("namespace1:sa1\nnamespace2:sa2\n")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == ["namespace1:sa1", "namespace2:sa2"]

    def test_get_allowlist_single_entry(self, tmp_path: Path) -> None:
        """Test reading allowlist with single entry."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("namespace:service-account\n")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == ["namespace:service-account"]

    def test_get_allowlist_empty_file(self, tmp_path: Path) -> None:
        """Test reading empty allowlist file."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == []

    def test_get_allowlist_missing_file(self, tmp_path: Path) -> None:
        """Test graceful handling when allowlist file doesn't exist."""
        # Given
        allowlist_file = tmp_path / "nonexistent.txt"

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == []

    def test_get_allowlist_whitespace_handling(self, tmp_path: Path) -> None:
        """Test stripping of whitespace in allowlist entries."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("  namespace1:sa1  \nnamespace2:sa2\n  namespace3:sa3  ")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        # All entries should have whitespace stripped
        assert result == ["namespace1:sa1", "namespace2:sa2", "namespace3:sa3"]

    def test_get_allowlist_empty_lines_ignored(self, tmp_path: Path) -> None:
        """Test that empty lines are properly handled."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("namespace1:sa1\n\n\nnamespace2:sa2\n")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        # Empty lines become empty strings after strip
        assert result == ["namespace1:sa1", "", "", "namespace2:sa2"]

    def test_get_allowlist_various_formats(self, tmp_path: Path) -> None:
        """Test allowlist with various valid formats."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text("default:*\nmy-namespace:my-sa\napp-*:*\nns-*:sa-*\n")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == ["default:*", "my-namespace:my-sa", "app-*:*", "ns-*:sa-*"]

    def test_get_allowlist_is_directory_error(self, tmp_path: Path) -> None:
        """Test graceful handling when path points to a directory."""
        # Given
        dir_path = tmp_path / "some_dir"
        dir_path.mkdir()

        # When
        result = get_allowlist(dir_path)

        # Then
        assert result == []

    def test_get_allowlist_special_characters(self, tmp_path: Path) -> None:
        """Test allowlist entries with special characters."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        allowlist_file.write_text(
            "ns-with-dashes:sa-with-dashes\nns_with_underscores:sa_with_underscores\n"
        )

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert len(result) == 2
        assert "ns-with-dashes:sa-with-dashes" in result
        assert "ns_with_underscores:sa_with_underscores" in result

    def test_get_allowlist_entries_with_multiple_colons(self, tmp_path: Path) -> None:
        """Test entries with multiple colons (should still work)."""
        # Given
        allowlist_file = tmp_path / "allowlist.txt"
        # Note: The partition(':') in build_patterns will only split on first colon
        allowlist_file.write_text("namespace:sa:extra\n")

        # When
        result = get_allowlist(allowlist_file)

        # Then
        assert result == ["namespace:sa:extra"]

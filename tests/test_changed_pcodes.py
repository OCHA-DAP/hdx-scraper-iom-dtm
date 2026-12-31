from datetime import UTC, datetime

import pytest

from hdx.scraper.iom_dtm.changed_pcodes import blank_changed_pcodes

CONFIGURATION = {
    "changed_pcodes": {"MLI": ["MLI.001", "MLI.001.001", "MLI.004.002"]},
    "changed_pcodes_other_admin1": ["MLI.004.002"],
    "changed_pcodes_until": {"MLI": "2023-09-01"},
}


@pytest.mark.parametrize(
    "admin_level,codes,expected",
    [
        # Unchanged admin 2 in a changed admin 1
        (2, ["MLI.001", "MLI.001.003"], ["MLI.001", "MLI.001.003"]),
        # Changed admin 2, whose admin 1 is kept unless it is mostly elsewhere
        (2, ["MLI.001", "MLI.001.001"], ["MLI.001", ""]),
        (2, ["MLI.004", "MLI.004.002"], ["", ""]),
        # Admin 2 not matched so not known if it has changed
        (2, ["MLI.001", ""], ["MLI.001", ""]),
        (1, ["MLI.001", ""], ["", ""]),
        (1, ["MLI.004", ""], ["MLI.004", ""]),
    ],
)
def test_blank_changed_pcodes(admin_level, codes, expected):
    names = [f"Name of {code}" if code else "" for code in codes]
    blank_changed_pcodes(
        CONFIGURATION,
        "MLI",
        admin_level,
        codes,
        names,
        datetime(2023, 8, 31, tzinfo=UTC),
    )
    assert codes == expected
    assert names == [f"Name of {code}" if code else "" for code in expected]


def test_current_boundaries():
    codes = ["MLI.001", "MLI.001.001"]
    date = datetime(2023, 9, 1, tzinfo=UTC)
    blank_changed_pcodes(CONFIGURATION, "MLI", 2, codes, ["Kayes", "Kayes"], date)
    assert codes == ["MLI.001", "MLI.001.001"]

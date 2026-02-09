"""Tests for the DataFrame transformer."""

from src.transformers.dataframe_transformer import to_dataframe


def test_to_dataframe_flattens_pages():
    """Verify that multiple pages are merged into a single DataFrame."""
    page_1 = [
        {
            "id": 1,
            "title": "Article One",
            "published_at": "2024-01-01",
            "url": "https://example.com/1",
            "comments_count": 5,
            "positive_reactions_count": 10,
            "tag_list": ["python"],
            "user": {"username": "alice"},
        },
    ]
    page_2 = [
        {
            "id": 2,
            "title": "Article Two",
            "published_at": "2024-01-02",
            "url": "https://example.com/2",
            "comments_count": 3,
            "positive_reactions_count": 7,
            "tag_list": ["data"],
            "user": {"username": "bob"},
        },
    ]

    # Call the underlying function (not the Prefect task wrapper) for unit testing
    df = to_dataframe.fn([page_1, page_2])

    assert len(df) == 2
    assert list(df.columns) == [
        "id",
        "title",
        "published_at",
        "url",
        "comments_count",
        "positive_reactions_count",
        "tag_list",
        "user.username",
    ]
    assert df.iloc[0]["title"] == "Article One"
    assert df.iloc[1]["user.username"] == "bob"


def test_to_dataframe_custom_columns():
    """Verify that a custom column list is respected."""
    page = [
        {
            "id": 1,
            "title": "Hello",
            "published_at": "2024-01-01",
            "url": "https://example.com/1",
            "comments_count": 0,
            "positive_reactions_count": 0,
            "tag_list": [],
            "user": {"username": "eve"},
        },
    ]
    df = to_dataframe.fn([page], columns=["id", "title"])

    assert list(df.columns) == ["id", "title"]
    assert len(df) == 1

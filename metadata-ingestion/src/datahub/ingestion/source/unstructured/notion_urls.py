import re

# Notion's API and "Copy link" return app.notion.com links; notion.so is the older form.
_NOTION_HOST = re.compile(r"(?:^|[/.])notion\.(?:so|com)/", re.IGNORECASE)


def is_notion_url(value: str) -> bool:
    return _NOTION_HOST.search(value) is not None

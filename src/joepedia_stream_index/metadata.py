import string
from importlib.metadata import metadata


# https://packaging.python.org/en/latest/specifications/well-known-project-urls/#label-normalization
def normalize_project_url_label(project_url: str) -> tuple[str, str]:
    (label, url) = project_url.split(", ", 1)
    chars_to_remove = string.punctuation + string.whitespace
    removal_map = str.maketrans("", "", chars_to_remove)
    return (label.translate(removal_map).lower(), url)


meta = metadata("joepedia-stream-index")

name = meta["Name"]
urls = dict(normalize_project_url_label(url) for url in meta.get_all("Project-URL", []))
source_url = urls.get("source", None)

from typing import Optional

from services.data.db_utils import DBResponse
import copy

# Match Metaflow client limits in metaflow/tagging_util.py
MAX_USER_TAG_SET_SIZE = 50
MAX_TAG_SIZE = 500


def validate_tag(tag: str) -> Optional[str]:
    """Validate a single tag value against Metaflow client tagging rules.

    Returns an error description if invalid, or None if valid.
    """
    if not isinstance(tag, str):
        return "All tag values must be strings"
    try:
        tag.encode("utf-8")
    except UnicodeError:
        return "Tags must be UTF-8 encodable"
    if not len(tag):
        return "Tags must not be empty string"
    if len(tag) > MAX_TAG_SIZE:
        return "Tag is too long %d > %d" % (len(tag), MAX_TAG_SIZE)
    return None


def validate_tag_set_size(tags, existing_tags=None) -> Optional[str]:
    """Ensure user tag count stays within MAX_USER_TAG_SET_SIZE.

    Permits mutations that do not grow an already oversized existing tag set so
    callers can remediate legacy oversized sets.
    """
    tag_set = frozenset(tags)
    if len(tag_set) > MAX_USER_TAG_SET_SIZE:
        if existing_tags is None or len(frozenset(existing_tags)) < len(tag_set):
            return "Cannot increase size of tag set beyond %d" % (
                MAX_USER_TAG_SET_SIZE,
            )
    return None


def validate_tags(tags, existing_tags=None) -> Optional[str]:
    """Validate a tag collection's set size and each tag value."""
    tag_set = frozenset(tags)
    size_err = validate_tag_set_size(tag_set, existing_tags=existing_tags)
    if size_err is not None:
        return size_err
    for tag in tag_set:
        tag_err = validate_tag(tag)
        if tag_err is not None:
            return tag_err
    return None


async def apply_run_tags_to_db_response(
    flow_id, run_number, run_table_postgres, db_response: DBResponse
) -> DBResponse:
    """
    We want read APIs to return steps, tasks and artifact objects with tags
    and system_tags set to their ancestral Run.

    This is a prerequisite for supporting Run-based tag mutation.

    Kept rather than removed, now that metadata_service reads get run tags from
    the runs_v3 join instead (see _RunTagsJoinMixin in postgres_async_db.py).
    Two callers still need the post-query form:

    1. Write paths -- step.py add_step and task.py add_task. The response there
       is built from the INSERT, not from a SELECT, so there is no query to hang
       the join off. Getting run tags any other way would mean re-fetching the
       row after writing it, which is strictly more work than this helper.
    2. ui_backend_service -- ws.py, api/utils.py and api/search.py all still
       call this on their own read paths. Those handlers do not go through the
       metadata_service read tables, so moving them to the join is a separate
       change and is deliberately out of scope here.

    The join is the faster path and should be preferred wherever a read already
    issues a SELECT; this helper covers the cases where one does not.
    """
    # we will return a modified copy of db_response
    new_db_response = copy.deepcopy(db_response)
    # Only replace tags if response code is legit
    # Object creation ought to return 201 (let's prepare for that)
    if new_db_response.response_code not in (200, 201):
        return new_db_response
    if isinstance(new_db_response.body, list):
        items_to_modify = new_db_response.body
    else:
        items_to_modify = [new_db_response.body]
    if not items_to_modify:
        return new_db_response
    # items_to_modify now references all the items we want to modify

    # The ancestral run must be successfully read from DB
    db_response_for_run = await run_table_postgres.get_run(flow_id, run_number)
    if db_response_for_run.response_code != 200:
        return DBResponse(response_code=500, body=db_response_for_run.body)
    run = db_response_for_run.body
    for item_as_dict in items_to_modify:
        item_as_dict["tags"] = run["tags"]
        item_as_dict["system_tags"] = run["system_tags"]
    return new_db_response

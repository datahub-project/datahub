import hashlib
import json
import logging
import sys
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from typing import (
    Callable,
    Deque,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Union,
)

import requests
from pydantic import BaseModel, ConfigDict, SkipValidation

from datahub.ingestion.source.qlik_sense.config import Constant, QlikSourceConfig
from datahub.ingestion.source.qlik_sense.data_classes import (
    App,
    DataModelTable,
    Item,
    LineageUpstreams,
    ListedDataset,
    ReloadStatement,
    Sheet,
    Space,
    UnchangedApp,
    UnreadItem,
)
from datahub.ingestion.source.qlik_sense.report_text import describe_error
from datahub.ingestion.source.qlik_sense.script_lineage import (
    DataConnectionInfo,
    infer_data_connection,
)
from datahub.ingestion.source.qlik_sense.websocket_connection import (
    RefusedConnectionBudget,
    WebsocketConnection,
)
from datahub.utilities.backpressure_aware_executor import BackpressureAwareExecutor

logger = logging.getLogger(__name__)

# Called with an app id and fingerprint; True skips reading that app.
IsUnchanged = Callable[[str, str], bool]


# The unread item a failed data connection listing records.
UNREAD_DATA_CONNECTIONS = "data connections"
UNREAD_SPACES = "spaces"


def log_read_error(message: str) -> None:
    logger.warning(message)
    _, e, _ = sys.exc_info()
    if isinstance(e, requests.exceptions.HTTPError):
        logger.warning(f"HTTP status-code = {e.response.status_code}")
    logger.debug(msg=message, exc_info=e)


@dataclass
class ReadErrors:
    """Errors of the Engine reads for one app, passed down to every read so a
    failure is tied to the app it belongs to."""

    messages: List[str] = field(default_factory=list)
    # Batch reads that fell back to one request per object: slower, not partial.
    fallbacks: List[str] = field(default_factory=list)
    # A sheet, or the list of sheets, could not be read, so the app's sheets
    # are not all known.
    sheets_unread: bool = False
    # Qlik Cloud answered 404 for the app's lineage graph.
    lineage_graph_missing: bool = False
    # Labels of the app's lineage graph table nodes that matched no data model
    # table.
    unmatched_graph_tables: List[str] = field(default_factory=list)

    def record(self, message: str) -> None:
        log_read_error(message)
        self.messages.append(message)

    def record_fallback(self, message: str) -> None:
        logger.info(message)
        self.fallbacks.append(message)


class SpaceItem(BaseModel):
    model_config = ConfigDict(frozen=True)

    space_id: str
    # The item as the API listed it, kept as it is rather than copied.
    item: SkipValidation[Dict]


class _SpaceListing(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    space_id: str
    items: SkipValidation[Iterator[Dict]]


class QlikBaseAPI(ABC):
    """Cloud and Enterprise differ in how spaces, items and data connections are
    listed, but read apps from the Engine the same way."""

    def __init__(self, config: QlikSourceConfig) -> None:
        self.config = config
        self.spaces: Dict[str, str] = {}
        self.users: Dict[str, str] = {}
        # User ids whose lookup failed, with the cause, so each is tried once
        # and reported once.
        self.failed_user_lookups: Dict[str, str] = {}
        # Spaces and items that failed to load, so the source can report them.
        self.unread_items: List[UnreadItem] = []
        # Apps read again because checking whether they changed failed.
        self.change_check_failures: List[str] = []
        # Datasets whose lineage graph could not be read.
        self.lineage_read_failures: List[str] = []
        self.reload_statement_read_failures: List[str] = []
        self.field_lineage_failures: List[str] = []
        # Apps opened without their data because opening them with it failed.
        self.opened_without_data: List[str] = []
        # Scripts apps include that could not be read, as path and reason.
        self.include_read_failures: List[str] = []
        # Engine sessions reopened mid-read after the Engine closed them.
        self.engine_reconnects: List[str] = []
        # Set where app reads wait for an Engine that refuses connections.
        self.engine_refusals: Optional[RefusedConnectionBudget] = None

    def _record_failed_user_lookup(self, user_id: str, e: Exception) -> None:
        log_read_error(f"Unable to fetch user with id {user_id}. Exception: {e}")
        self.failed_user_lookups[user_id] = describe_error(e)

    # Why the datasets of every space could not be listed, if they couldn't.
    dataset_listing_error: Optional[str] = None

    def _record_unread(self, name: str, message: str, e: Exception) -> None:
        log_read_error(message)
        self.unread_items.append(UnreadItem(name=name, cause=describe_error(e)))

    @abstractmethod
    def get_spaces(self) -> List[Space]: ...

    @abstractmethod
    def get_user_name(self, user_id: str) -> Optional[str]: ...

    @abstractmethod
    def get_data_connections(self) -> Dict[str, DataConnectionInfo]: ...

    def list_datasets(self) -> Optional[List[ListedDataset]]:
        """Datasets of every space, or None when they could not be listed."""
        # Enterprise on Windows has no Qlik datasets.
        return []

    def get_reload_statements(self, app_id: str) -> List[ReloadStatement]:
        """Statements of the app's last reload."""
        # Enterprise on Windows does not record them.
        return []

    def get_lineage_upstreams(self, qri: str) -> LineageUpstreams:
        # Enterprise on Windows has no lineage graph.
        return LineageUpstreams()

    def get_database_labels(self, qri: str) -> Dict[str, str]:
        # Enterprise on Windows has no lineage graph.
        return {}

    @abstractmethod
    def _list_items(self, space_id: str) -> Iterable[Dict]:
        """Raw items of a space, recording the space as unread when listing fails."""

    @abstractmethod
    def _load_item(
        self, item: Dict, is_unchanged: Optional[IsUnchanged]
    ) -> Union[Item, UnchangedApp, None]:
        """Reads one listed item, recording it as unread when that fails."""

    @abstractmethod
    def _app_change_inputs(self, app_id: str, listed: Dict) -> Optional[Dict]:
        """What the app's read depends on that is cheap to fetch without reading
        it, from its listing and lighter API calls. None when it can't be had,
        after recording why in change_check_failures. It may raise instead:
        _read_or_skip_app records the error and reads the app."""

    def _app_fingerprint(self, app_id: str, listed: Dict) -> Optional[str]:
        inputs = self._app_change_inputs(app_id, listed)
        if inputs is None:
            return None
        return hashlib.sha256(
            json.dumps(inputs, sort_keys=True).encode("utf-8")
        ).hexdigest()

    def _read_or_skip_app(
        self,
        app_id: str,
        listed: Dict,
        is_unchanged: Optional[IsUnchanged],
        read_app: Callable[[], Optional[App]],
    ) -> Union[App, UnchangedApp, None]:
        fingerprint: Optional[str] = None
        if is_unchanged:
            # Dropping the app here would let stale entity removal delete it, so
            # any error while checking for changes falls back to reading it.
            try:
                fingerprint = self._app_fingerprint(app_id, listed)
                if fingerprint and is_unchanged(app_id, fingerprint):
                    return UnchangedApp(id=app_id, fingerprint=fingerprint)
            except Exception as e:
                logger.warning(
                    f"Unable to check whether app {app_id} changed, reading it "
                    f"instead. Exception: {e}"
                )
                self.change_check_failures.append(f"{app_id}: {describe_error(e)}")
        app = read_app()
        if app is not None:
            app.fingerprint = fingerprint
        return app

    @abstractmethod
    def _open_engine(self, app_id: str) -> WebsocketConnection: ...

    @staticmethod
    def _open_doc(
        websocket_connection: WebsocketConnection, app_id: str, with_data: bool
    ) -> None:
        websocket_connection.websocket_send_request(
            method=Constant.OPENDOC,
            # Without its data the app has no data model to read, but it opens
            # much faster on large sites.
            params={Constant.QDOCNAME: app_id, Constant.QNODATA: not with_data},
        )

    @abstractmethod
    def _sheet_meta(self, meta: Dict, sheet_id: str) -> Optional[Dict]:
        """Sheet fields from the sheet layout's qMeta, None to leave the sheet out."""

    def get_items(
        self, space_ids: Sequence[str], is_unchanged: Optional[IsUnchanged] = None
    ) -> Iterable[Union[Item, UnchangedApp]]:
        """Items of all the spaces, read by one pool of workers, so sites with
        many small spaces or streams are read in parallel too. Items are taken
        from the spaces in turn, so a large space does not hold back the rest."""
        # REST and Engine reads are network-bound; the GIL is only held while
        # decoding replies.
        for future in BackpressureAwareExecutor.map(
            self._load_item_or_record,
            (
                (listed.space_id, listed.item, is_unchanged)
                for listed in self._items_in_turn(space_ids)
            ),
            max_workers=self.config.resolved_max_workers(),
        ):
            item = future.result()
            if item:
                yield item

    def _items_in_turn(self, space_ids: Sequence[str]) -> Iterator[SpaceItem]:
        # Each space is listed only when its turn first comes, so a slow
        # listing does not hold back the items already listed.
        unlisted = iter(space_ids)
        listings: Deque[_SpaceListing] = deque()
        while True:
            space_id = next(unlisted, None)
            if space_id is not None:
                listings.appendleft(
                    _SpaceListing(
                        space_id=space_id, items=iter(self._list_items(space_id))
                    )
                )
            elif not listings:
                return
            listing = listings.popleft()
            item = next(listing.items, None)
            if item is not None:
                yield SpaceItem(space_id=listing.space_id, item=item)
                listings.append(listing)

    def _load_item_or_record(
        self, space_id: str, item: Dict, is_unchanged: Optional[IsUnchanged]
    ) -> Union[Item, UnchangedApp, None]:
        try:
            return self._load_item(item, is_unchanged)
        except Exception as e:
            item_id = item.get(Constant.RESOURCEID) or item.get(Constant.ID)
            self._record_unread(
                f"item {item_id} of space {space_id}",
                f"Unable to load item {item_id}. Exception: {e}",
                e,
            )
        return None

    @staticmethod
    def _infer_connection(
        name: str, connection: Dict, descriptor_keys: Sequence[str]
    ) -> DataConnectionInfo:
        descriptor = ";".join(str(connection.get(key) or "") for key in descriptor_keys)
        return infer_data_connection(name, descriptor)

    @staticmethod
    def _finish_read(app: App, errors: ReadErrors) -> App:
        app.read_errors = errors.messages
        app.sheets_complete = not errors.sheets_unread
        app.read_fallbacks = errors.fallbacks
        return app

    def _close_engine(
        self, websocket_connection: WebsocketConnection, app_id: str
    ) -> None:
        self.engine_reconnects.extend(
            f"{app_id}: {reason}" for reason in websocket_connection.reconnect_reasons
        )
        try:
            websocket_connection.close_websocket()
        except Exception as e:
            logger.debug(f"Unable to close Engine session of app {app_id}: {e}")

    @staticmethod
    def _read_data_model(
        websocket_connection: WebsocketConnection, app_id: str, errors: "ReadErrors"
    ) -> List[DataModelTable]:
        try:
            return [
                DataModelTable.from_engine(table)
                for table in websocket_connection.get_data_model_tables()
                if not table.get("qIsSynthetic")
            ]
        except Exception as e:
            errors.record(
                f"Unable to read the data model of app {app_id}. Exception: {e}"
            )
            return []

    @staticmethod
    def _read_load_script(
        websocket_connection: WebsocketConnection,
        app_id: str,
        on_error: Callable[[str], None],
    ) -> Optional[str]:
        try:
            script = websocket_connection.get_script()
            logger.debug(f"App {app_id} load script has {len(script)} characters")
            return script
        except Exception as e:
            on_error(f"Unable to fetch load script of app {app_id}. Exception: {e}")
        return None

    @staticmethod
    def _read_variables(
        websocket_connection: WebsocketConnection, app_id: str
    ) -> Optional[Dict[str, str]]:
        # Without the variables, charts that expand one link to every table of
        # the app, as before, so a failed read leaves the app complete; None
        # tells the source to keep lineage that depends on them.
        try:
            return websocket_connection.get_variables()
        except Exception as e:
            log_read_error(f"Unable to read the variables of app {app_id}: {e}")
        return None

    def _get_sheet(
        self,
        websocket_connection: WebsocketConnection,
        sheet_id: str,
        errors: ReadErrors,
        keep_private: bool,
    ) -> Optional[Sheet]:
        try:
            websocket_connection.websocket_send_request(
                method="GetObject", params={"qId": sheet_id}
            )
            response = websocket_connection.websocket_send_request(method="GetLayout")
            sheet_dict = response[Constant.QLAYOUT]
            meta = self._sheet_meta(sheet_dict[Constant.QMETA], sheet_id)
            if meta is None:
                return None
            if not keep_private and meta.get(Constant.PUBLISHED) is False:
                # A user's own sheet in a published app, which only they see.
                logger.debug(f"Skipping private sheet {sheet_id}")
                return None
            sheet = Sheet.model_validate(meta)
            if Constant.QCHILDLIST not in sheet_dict:
                logger.debug(f"Sheet {sheet.title} with id {sheet_id} has no charts")
                return sheet
            properties = websocket_connection.get_object_properties(
                on_fallback=lambda message: errors.record_fallback(
                    f"Sheet {sheet_id}: {message}"
                )
            )
            # Only a chart that could not be read leaves the sheet's chart list
            # incomplete; a chart whose measures were not read is still listed.
            unread_charts: List[str] = []

            def on_chart_error(message: str) -> None:
                unread_charts.append(message)
                errors.record(message)

            for i, chart_dict in enumerate(
                sheet_dict[Constant.QCHILDLIST][Constant.QITEMS]
            ):
                for chart in websocket_connection.get_charts(
                    chart_dict[Constant.QINFO][Constant.QID],
                    sheet_id,
                    on_error=on_chart_error,
                    properties=properties,
                    on_measure_error=errors.record,
                ):
                    if not chart.title:
                        chart.title = f"Object {i + 1} of Sheet '{sheet.title}'"
                    sheet.charts.append(chart)
            sheet.charts_complete = not unread_charts
            return sheet
        except Exception as e:
            errors.record(f"Unable to fetch sheet with id {sheet_id}. Exception: {e}")
            errors.sheets_unread = True
        return None

    def _get_app_sheets(
        self,
        websocket_connection: WebsocketConnection,
        app_id: str,
        errors: ReadErrors,
        keep_private: bool = True,
    ) -> List[Sheet]:
        sheets: List[Sheet] = []
        if not self.config.include_sheets_and_charts:
            return sheets
        try:
            response = websocket_connection.websocket_send_request(
                method="GetObjects",
                params={"qOptions": {"qTypes": ["sheet"]}},
            )
            for sheet_dict in response[Constant.QLIST]:
                with websocket_connection.restore_handle():
                    sheet = self._get_sheet(
                        websocket_connection,
                        sheet_dict[Constant.QINFO][Constant.QID],
                        errors,
                        keep_private,
                    )
                if sheet:
                    sheets.append(sheet)
            websocket_connection.add_master_measure_definitions(
                sheets, on_error=errors.record, on_fallback=errors.record_fallback
            )
        except Exception as e:
            errors.record(f"Unable to fetch sheets for app {app_id}. Exception: {e}")
            errors.sheets_unread = True
        return sheets

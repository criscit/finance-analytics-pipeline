"""Google Sheets table management module."""

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import pairwise
from typing import Any, ClassVar

from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build

from src.duckdb_utils import get_ordered_columns_for_sheets
from src.logging_config import logger
from src.utils import parse_date_string


@dataclass
class SourceFilterConfig:
    """Configuration for source-based row filtering operations."""

    column_index: int
    value: str
    num_columns: int = 14


class GoogleSheetsTableManager:
    """Manages Google Sheets table operations with a single service instance."""

    SCOPES: ClassVar[list[str]] = ["https://www.googleapis.com/auth/spreadsheets"]

    def __init__(self, credentials_path: str):
        """Initialize the Google Sheets service."""
        self.creds = Credentials.from_service_account_file(credentials_path, scopes=self.SCOPES)  # type: ignore[no-untyped-call]
        self.sheets_service = build("sheets", "v4", credentials=self.creds)

    def get_or_create_sheet(self, spreadsheet_id: str, sheet_name: str) -> int:
        """
        Get existing sheet ID or create a new sheet if it doesn't exist.

        Args:
            spreadsheet_id (str): The ID of the Google Spreadsheet
            sheet_name (str): Name of the sheet to get or create

        Returns:
            int: Sheet ID
        """
        try:
            ss = (
                self.sheets_service.spreadsheets()
                .get(spreadsheetId=spreadsheet_id)
                .execute(num_retries=3)
            )
            sheet = next((s for s in ss["sheets"] if s["properties"]["title"] == sheet_name), None)

            if sheet:
                return int(sheet["properties"]["sheetId"])
            r = (
                self.sheets_service.spreadsheets()
                .batchUpdate(
                    spreadsheetId=spreadsheet_id,
                    body={"requests": [{"addSheet": {"properties": {"title": sheet_name}}}]},
                )
                .execute()
            )
            return int(r["replies"][0]["addSheet"]["properties"]["sheetId"])

        except Exception as e:
            logger.error("Error getting or creating sheet: {}", e)
            raise

    def find_table_by_name(self, spreadsheet_id: str, sheet_id: int, table_name: str) -> str | None:
        """
        Find a table with the given name in the specified sheet.

        Args:
            spreadsheet_id (str): The ID of the Google Spreadsheet
            sheet_id (int): The ID of the sheet to check
            table_name (str): Name of the table to check for

        Returns:
            str or None: Table ID if table exists, None otherwise
        """
        try:
            spreadsheet = (
                self.sheets_service.spreadsheets()
                .get(spreadsheetId=spreadsheet_id, includeGridData=False)
                .execute(num_retries=3)
            )

            # Check each sheet for tables
            for sheet in spreadsheet.get("sheets", []):
                if sheet["properties"]["sheetId"] == sheet_id:
                    tables = sheet.get("tables", [])

                    # Check if any table has the matching name
                    for table in tables:
                        if table.get("name") == table_name:
                            return str(table.get("tableId"))

            return None

        except Exception as e:
            logger.error("Error finding table: {}", e)
            return None

    def create_table(self, spreadsheet_id: str, sheet_id: int, table_name: str) -> str:
        """
        Create a table structure with predefined columns for financial data.

        Args:
            spreadsheet_id (str): The ID of the Google Spreadsheet
            sheet_id (int): The ID of the sheet
            table_name (str): Name of the table to create

        Returns:
            str: Table ID of the created table
        """
        # Generate a unique table ID
        table_id = f"table_{uuid.uuid4().hex[:8]}"

        add_table_req = {
            "requests": [
                {"clearBasicFilter": {"sheetId": sheet_id}},
                {
                    "addTable": {
                        "table": {
                            "name": table_name,
                            "tableId": table_id,
                            "range": {
                                "sheetId": sheet_id,
                                "startRowIndex": 0,
                                "startColumnIndex": 0,
                                "endColumnIndex": 9,
                            },
                            "columnProperties": [
                                {
                                    "columnIndex": 0,
                                    "columnName": "DateTime",
                                },
                                {
                                    "columnIndex": 1,
                                    "columnName": "Platform Name",
                                    "columnType": "DROPDOWN",
                                    "dataValidationRule": {
                                        "condition": {
                                            "type": "ONE_OF_LIST",
                                            "values": [
                                                {"userEnteredValue": "T Bank"},
                                                {"userEnteredValue": "BakAi Bank"},
                                                {"userEnteredValue": "Binance"},
                                                {"userEnteredValue": "Bybit"},
                                                {"userEnteredValue": "Telegram"},
                                                {"userEnteredValue": "WB"},
                                                {"userEnteredValue": "Ozon"},
                                            ],
                                        },
                                    },
                                },
                                {
                                    "columnIndex": 2,
                                    "columnName": "Expense Type",
                                    "columnType": "TEXT",
                                },
                                {"columnIndex": 3, "columnName": "Category", "columnType": "TEXT"},
                                {
                                    "columnIndex": 4,
                                    "columnName": "SubCategory",
                                    "columnType": "TEXT",
                                },
                                {
                                    "columnIndex": 5,
                                    "columnName": "Description",
                                    "columnType": "TEXT",
                                },
                                {
                                    "columnIndex": 6,
                                    "columnName": "Amount, RUB",
                                },
                                {
                                    "columnIndex": 7,
                                    "columnName": "Amount, USD",
                                },
                                {"columnIndex": 8, "columnName": "Comment", "columnType": "TEXT"},
                            ],
                        }
                    }
                },
            ]
        }

        try:
            reply = (
                self.sheets_service.spreadsheets()
                .batchUpdate(
                    spreadsheetId=spreadsheet_id, body={"requests": add_table_req["requests"]}
                )
                .execute()
            )
            return str(reply["replies"][1]["addTable"]["table"]["tableId"])

        except Exception as e:
            logger.error("Error creating table structure: {}", e)
            raise

    def _format_transaction_rows(
        self, spreadsheet_id: str, sheet_id: int, updated_range: str, rub_index: int = 5
    ) -> None:
        """
        Format timestamps and reporting amounts for newly appended rows.

        Args:
            spreadsheet_id: The ID of the Google Spreadsheet
            sheet_id: The ID of the sheet
            updated_range: The range that was just updated (e.g., "Sheet1!A2:F10")
        """
        try:
            # Parse the updated range to get row numbers
            # Format: "SheetName!A2:F10"
            if "!" in updated_range:
                range_part = updated_range.split("!")[1]
                # Extract start and end row numbers
                # Range format: A2:F10
                start_cell = range_part.split(":")[0]
                end_cell = range_part.split(":")[1]

                # Extract row numbers (e.g., "A2" -> 2, "F10" -> 10)
                import re

                start_match = re.search(r"\d+", start_cell)
                end_match = re.search(r"\d+", end_cell)
                if not start_match or not end_match:
                    raise ValueError(f"Invalid range format: {updated_range}")

                start_row = int(start_match.group())
                end_row = int(end_match.group())

                formats = [
                    (0, 1, "DATE_TIME", "yyyy-mm-dd hh:mm:ss"),
                    (rub_index, rub_index + 2, "NUMBER", "#,##0.00"),
                ]
                format_request = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": start_row - 1,
                                    "endRowIndex": end_row,
                                    "startColumnIndex": first,
                                    "endColumnIndex": last,
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "numberFormat": {"type": kind, "pattern": pattern}
                                    }
                                },
                                "fields": "userEnteredFormat.numberFormat",
                            }
                        }
                        for first, last, kind, pattern in formats
                    ]
                }

                self.sheets_service.spreadsheets().batchUpdate(
                    spreadsheetId=spreadsheet_id, body=format_request
                ).execute()

                logger.info("Applied transaction formatting to rows {} to {}", start_row, end_row)
        except Exception as e:
            logger.warning("Could not apply transaction formatting: {}", e)
            # Don't raise - formatting is nice to have but not critical

    def read_existing_data(
        self, spreadsheet_id: str, sheet_name: str, table_name: str
    ) -> list[list[str]]:
        """
        Read existing data from Google Sheets table.

        Args:
            spreadsheet_id (str): The ID of the Google Spreadsheet
            sheet_name (str): Name of the sheet
            table_name (str): Name of the table to read from

        Returns:
            list[list[str]]: Existing data rows (without headers)
        """
        try:
            # Get or create sheet
            sheet_id = self.get_or_create_sheet(spreadsheet_id, sheet_name)

            # Check if table exists
            existing_table_id = self.find_table_by_name(spreadsheet_id, sheet_id, table_name)
            if not existing_table_id:
                logger.info("Table '{}' does not exist, returning empty data", table_name)
                return []

            # Get the sheet name for reading data
            spreadsheet = (
                self.sheets_service.spreadsheets()
                .get(spreadsheetId=spreadsheet_id)
                .execute(num_retries=3)
            )
            actual_sheet_name = None
            for sheet in spreadsheet.get("sheets", []):
                if sheet["properties"]["sheetId"] == sheet_id:
                    actual_sheet_name = sheet["properties"]["title"]
                    break

            if not actual_sheet_name:
                raise Exception(f"Could not find sheet with ID {sheet_id}")

            title = actual_sheet_name.replace("'", "''")
            range_name = f"'{title}'!A:I"
            result = (
                self.sheets_service.spreadsheets()
                .values()
                .get(
                    spreadsheetId=spreadsheet_id,
                    range=range_name,
                    valueRenderOption="UNFORMATTED_VALUE",
                    dateTimeRenderOption="SERIAL_NUMBER",
                )
                .execute(num_retries=3)
            )

            values = result.get("values", [])
            if not values:
                return []

            if values[0] != get_ordered_columns_for_sheets():
                raise ValueError("Unexpected Spendings header. Check the report before appending.")
            # Display formats depend on locale. A failed parse must not reset a watermark.
            rows = []
            for index, row in enumerate(values[1:], 2):
                if not row:
                    continue
                if isinstance(row[0], float | int):
                    instant = datetime(1899, 12, 30) + timedelta(seconds=round(row[0] * 86400))
                    row[0] = instant.isoformat(sep=" ")
                if parse_date_string(str(row[0])) is None:
                    raise ValueError(f"Unrecognized transaction date in row {index}")
                rows.append([str(value) for value in row])
            return rows

        except Exception as e:
            logger.error("Error reading existing data: {}", e)
            raise

    def _remove_empty_transaction_rows(
        self, spreadsheet_id: str, sheet: dict[str, Any], table_id: str
    ) -> None:
        """Remove empty runs within the transaction table, including reserved trailing rows."""
        table = next(t for t in sheet["tables"] if t["tableId"] == table_id)
        bounds = table["range"]
        props = sheet["properties"]
        start = bounds.get("startRowIndex", 0) + 1  # Keep the header.
        end = bounds.get("endRowIndex", props["gridProperties"]["rowCount"])
        if end <= start:
            return

        # A row deletion affects every column. Preserve formulas, notes and side data.
        title = props["title"].replace("'", "''")
        api = self.sheets_service.spreadsheets()
        result = api.get(
            spreadsheetId=spreadsheet_id,
            ranges=[f"'{title}'!{start + 1}:{end}"],
            fields=(
                "sheets(data(rowData(values(userEnteredValue,effectiveValue,note,"
                "hyperlink,pivotTable,dataSourceTable))))"
            ),
        ).execute(num_retries=3)
        rows = result["sheets"][0]["data"][0].get("rowData", [])
        # Sheets omits trailing empty rows from rowData.
        occupied = [index for index, row in enumerate(rows, start) if any(row.get("values", []))]
        requests = []
        for previous, following in pairwise([start - 1, *occupied, end]):
            if following == previous + 1:
                continue
            requests.append(
                {
                    "deleteDimension": {
                        "range": {
                            "sheetId": props["sheetId"],
                            "dimension": "ROWS",
                            "startIndex": previous + 1,
                            "endIndex": following,
                        }
                    }
                }
            )
        if requests:
            # Deleting bottom-up keeps the original row indices valid.
            api.batchUpdate(
                spreadsheetId=spreadsheet_id, body={"requests": requests[::-1]}
            ).execute()
            logger.info("Removed {} empty transaction rows", end - start - len(occupied))

    def append_rows(
        self, spreadsheet_id: str, sheet_name: str, table_name: str, sample_data: list[list[Any]]
    ) -> str:
        """
        Get or create table and append data to it.

        Args:
            spreadsheet_id (str): The ID of the Google Spreadsheet
            sheet_name (str): Name of the sheet to create/use
            table_name (str): Name of the table to create
            sample_data (List[List[Any]]): Data to append

        Returns:
            str: Table ID
        """
        try:
            # Get or create sheet
            sheet_id = self.get_or_create_sheet(spreadsheet_id, sheet_name)

            # Check if table already exists
            existing_table_id = self.find_table_by_name(spreadsheet_id, sheet_id, table_name)
            if existing_table_id:
                logger.info("Table '{}' already exists with ID: {}", table_name, existing_table_id)
                table_id = existing_table_id
            else:
                # Create the table
                table_id = self.create_table(spreadsheet_id, sheet_id, table_name)
                logger.info("Created new table '{}' with ID: {}", table_name, table_id)

            # Sheets appends below the entire formatted table, including unused rows.
            spreadsheet = (
                self.sheets_service.spreadsheets()
                .get(spreadsheetId=spreadsheet_id)
                .execute(num_retries=3)
            )
            target = next(
                s for s in spreadsheet["sheets"] if s["properties"]["sheetId"] == sheet_id
            )
            table = next(t for t in target["tables"] if t["tableId"] == table_id)
            columns = [column["columnName"] for column in table["columnProperties"]]
            if columns != get_ordered_columns_for_sheets() or any(
                len(row) != len(columns) for row in sample_data
            ):
                raise ValueError("Unexpected Spendings columns")
            self._remove_empty_transaction_rows(spreadsheet_id, target, table_id)
            title = target["properties"]["title"].replace("'", "''")
            range_name = f"'{title}'!A:{chr(64 + len(columns))}"
            body = {"values": sample_data}

            result = (
                self.sheets_service.spreadsheets()
                .values()
                .append(
                    spreadsheetId=spreadsheet_id,
                    range=range_name,
                    valueInputOption="USER_ENTERED",
                    insertDataOption="INSERT_ROWS",
                    body=body,
                )
                .execute()
            )

            # Get the range of rows that were just appended
            updated_range = result.get("updates", {}).get("updatedRange", "")
            if updated_range:
                # Format the date column (column A) with proper date format
                self._format_transaction_rows(
                    spreadsheet_id, sheet_id, updated_range, columns.index("Amount, RUB")
                )

            logger.info("Appended {} rows of data to table '{}'", len(sample_data), table_name)
            return table_id

        except Exception as e:
            logger.error("Error appending data: {}", e)
            raise

    def delete_rows_by_source(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        source_column_index: int,
        source_value: str,
    ) -> int:
        """
        Delete all rows where the source column matches the given value.

        Args:
            spreadsheet_id: The ID of the Google Spreadsheet
            sheet_name: Name of the sheet
            source_column_index: 0-based index of the source column
            source_value: Value to match for deletion

        Returns:
            int: Number of rows deleted
        """
        try:
            sheet_id = self.get_or_create_sheet(spreadsheet_id, sheet_name)

            # Get the actual sheet name
            spreadsheet = (
                self.sheets_service.spreadsheets().get(spreadsheetId=spreadsheet_id).execute()
            )
            actual_sheet_name = None
            for sheet in spreadsheet.get("sheets", []):
                if sheet["properties"]["sheetId"] == sheet_id:
                    actual_sheet_name = sheet["properties"]["title"]
                    break

            if not actual_sheet_name:
                raise Exception(f"Could not find sheet with ID {sheet_id}")

            # Read all data from the sheet
            range_name = f"{actual_sheet_name}!A:Z"
            result = (
                self.sheets_service.spreadsheets()
                .values()
                .get(spreadsheetId=spreadsheet_id, range=range_name)
                .execute(num_retries=3)
            )

            values = result.get("values", [])
            if not values or len(values) <= 1:
                logger.info("No data rows to delete")
                return 0

            # Find rows to delete (match source value), collect row indices in reverse order
            rows_to_delete = []
            for i, row in enumerate(values[1:], start=2):  # Start from 2 (skip header, 1-indexed)
                if len(row) > source_column_index and row[source_column_index] == source_value:
                    rows_to_delete.append(i)

            if not rows_to_delete:
                logger.info("No rows found with source='{}'", source_value)
                return 0

            # Delete rows in reverse order to maintain correct indices
            rows_to_delete.sort(reverse=True)
            delete_requests = []
            for row_num in rows_to_delete:
                delete_requests.append(
                    {
                        "deleteDimension": {
                            "range": {
                                "sheetId": sheet_id,
                                "dimension": "ROWS",
                                "startIndex": row_num - 1,  # 0-indexed
                                "endIndex": row_num,
                            }
                        }
                    }
                )

            if delete_requests:
                self.sheets_service.spreadsheets().batchUpdate(
                    spreadsheetId=spreadsheet_id, body={"requests": delete_requests}
                ).execute()

            logger.info("Deleted {} rows with source='{}'", len(rows_to_delete), source_value)
            return len(rows_to_delete)

        except Exception as e:
            logger.error("Error deleting rows by source: {}", e)
            raise

    def replace_rows_by_source(
        self,
        spreadsheet_id: str,
        sheet_name: str,
        source_filter: SourceFilterConfig,
        new_data: list[list[Any]],
    ) -> int:
        """
        Delete all rows with matching source value and insert new rows.

        Args:
            spreadsheet_id: The ID of the Google Spreadsheet
            sheet_name: Name of the sheet
            source_filter: Configuration for source column filtering
            new_data: New rows to insert (without header)

        Returns:
            int: Number of rows inserted
        """
        # Delete existing rows with this source
        deleted = self.delete_rows_by_source(
            spreadsheet_id, sheet_name, source_filter.column_index, source_filter.value
        )
        logger.info("Deleted {} existing rows before inserting new data", deleted)

        if not new_data:
            logger.info("No new data to insert")
            return 0

        # Get sheet info
        sheet_id = self.get_or_create_sheet(spreadsheet_id, sheet_name)
        spreadsheet = (
            self.sheets_service.spreadsheets()
            .get(spreadsheetId=spreadsheet_id)
            .execute(num_retries=3)
        )
        actual_sheet_name = None
        for sheet in spreadsheet.get("sheets", []):
            if sheet["properties"]["sheetId"] == sheet_id:
                actual_sheet_name = sheet["properties"]["title"]
                break

        if not actual_sheet_name:
            raise Exception(f"Could not find sheet with ID {sheet_id}")

        # Append new data
        col_letter = chr(ord("A") + source_filter.num_columns - 1)
        range_name = f"{actual_sheet_name}!A:{col_letter}"

        self.sheets_service.spreadsheets().values().append(
            spreadsheetId=spreadsheet_id,
            range=range_name,
            valueInputOption="USER_ENTERED",
            insertDataOption="INSERT_ROWS",
            body={"values": new_data},
        ).execute()

        logger.info("Inserted {} new rows with source='{}'", len(new_data), source_filter.value)
        return len(new_data)

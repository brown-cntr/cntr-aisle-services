"""
Unit tests for IngestionService
"""
from uuid import uuid4

import pytest
from unittest.mock import Mock, patch

from services.ingestion.src.bills_repository import DatabaseReadError
from services.ingestion.src.ingestion import EmptyDatabaseError, IngestionService
from services.ingestion.src.legiscan_client import LegiScanRateLimitError
from shared.models.bill import Bill, BillBody


@pytest.fixture
def mock_supabase ():
    m = Mock()
    m.table.return_value = m
    m.select.return_value = m
    m.insert.return_value = m
    m.update.return_value = m
    m.eq.return_value = m
    m.in_.return_value = m
    m.order.return_value = m
    m.limit.return_value = m
    return m


@pytest.fixture
def mock_legiscan():
    return Mock()


@pytest.fixture
def service(mock_supabase, mock_legiscan):
    with patch("services.ingestion.src.ingestion.get_supabase_client") as m_get:
        m_get.return_value = mock_supabase
        with patch("services.ingestion.src.ingestion.LegiScanClient") as m_cls:
            m_cls.return_value = mock_legiscan
            svc = IngestionService()
            svc.legiscan_client = mock_legiscan
            return svc


class TestIngestionService:
    """Tests for IngestionService.ingest_ai_bills orchestration."""

    def test_ingest_ai_bills_full_workflow(self, service, mock_supabase, mock_legiscan):
        search_results = [{"bill_id": "111", "relevance": 90}, {"bill_id": "222", "relevance": 85}]
        mock_legiscan.search_ai_bills.return_value = (search_results, {"count": 2})
        mock_legiscan.get_bills_from_search_results.return_value = [
            Bill(external_id="111", title="Bill 111", state="CA", year=2024, bill_number="AB111", body=BillBody.ASSEMBLY),
            Bill(external_id="222", title="Bill 222", state="CA", year=2024, bill_number="AB222", body=BillBody.ASSEMBLY),
        ]
        mock_supabase.execute.return_value.data = []

        count = service.ingest_ai_bills(incremental=False)

        assert count == 2
        mock_legiscan.search_ai_bills.assert_called_once()
        mock_legiscan.get_bills_from_search_results.assert_called_once()
        assert mock_supabase.insert.call_count == 2

    @patch("services.ingestion.src.ingestion.LegiScanClient")
    @patch("services.ingestion.src.ingestion.get_supabase_client")
    def test_ingest_ai_bills_incremental_skips_existing(self, mock_get_supabase, mock_legiscan_class, mock_supabase):
        mock_legiscan = Mock()
        mock_legiscan_class.return_value = mock_legiscan
        mock_get_supabase.return_value = mock_supabase
        mock_supabase.table.return_value = mock_supabase
        mock_supabase.select.return_value = mock_supabase
        mock_supabase.insert.return_value = mock_supabase
        mock_supabase.update.return_value = mock_supabase
        mock_supabase.eq.return_value = mock_supabase
        mock_supabase.order.return_value = mock_supabase
        mock_supabase.limit.return_value = mock_supabase
        mock_supabase.in_.return_value = mock_supabase

        mock_legiscan.search_ai_bills.return_value = (
            [{"bill_id": "111", "relevance": 90}, {"bill_id": "222", "relevance": 85}],
            {"count": 2},
        )
        mock_legiscan.get_bills_from_search_results.return_value = [
            Bill(external_id="111", title="Bill 111", state="CA", year=2024, bill_number="AB111", body=BillBody.ASSEMBLY),
        ]
        mock_supabase.execute.side_effect = [
            Mock(data=[{"state": "CA", "bill_number": "AB999", "external_id": "999", "version_date": None}]),
            Mock(data=[]),
            Mock(data=[{"legiscan_id": 222}]),
            Mock(data=[]),
            Mock(data=[{"id": str(uuid4())}]),
        ]

        svc = IngestionService()
        count = svc.ingest_ai_bills(incremental=True)

        assert count == 1
        call_kw = mock_legiscan.get_bills_from_search_results.call_args[1]
        assert 222 in call_kw.get("existing_legiscan_ids", set())


class TestIngestRateLimit:
    def test_ingest_stores_partial_bills_before_reraising(self):
        partial = [Bill(external_id="111", title="Bill 111", state="CA", year=2024, bill_number="AB111", body=BillBody.ASSEMBLY)]
        err = LegiScanRateLimitError("quota exceeded")
        err.partial_bills = partial
        legiscan = Mock()
        legiscan.search_ai_bills.return_value = ([{"bill_id": 111, "relevance": 90}], {"count": 1})
        legiscan.get_bills_from_search_results.side_effect = err
        repo = Mock()
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(LegiScanRateLimitError):
            svc.ingest_ai_bills(incremental=False)
        repo.store_bills.assert_called_once_with(partial)

    def test_ingest_dry_run_does_not_store_partial_bills(self):
        err = LegiScanRateLimitError("quota exceeded")
        err.partial_bills = [Mock()]
        legiscan = Mock()
        legiscan.search_ai_bills.return_value = ([{"bill_id": 111, "relevance": 90}], {"count": 1})
        legiscan.get_bills_from_search_results.side_effect = err
        repo = Mock()
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(LegiScanRateLimitError):
            svc.ingest_ai_bills(incremental=False, dry_run=True)
        repo.store_bills.assert_not_called()


class TestSyncRateLimit:
    """Rate-limit/quota errors must stop sync instead of being skipped per bill."""

    def _service(self, legiscan):
        repo = Mock()
        repo.get_distinct_session_ids.return_value = [1, 2]
        repo.get_change_hashes_for_session.return_value = {111: "old", 222: "old"}
        return IngestionService(legiscan_client=legiscan, bills_repository=repo), repo

    def test_sync_stops_on_rate_limit_error(self):
        legiscan = Mock()
        legiscan.get_master_list_raw.return_value = {111: "new", 222: "new"}
        legiscan.get_bill.side_effect = LegiScanRateLimitError("quota exceeded")
        svc, repo = self._service(legiscan)

        with pytest.raises(LegiScanRateLimitError):
            svc.sync_bills()
        assert legiscan.get_bill.call_count == 1
        repo.update_bill_by_legiscan_id.assert_not_called()

    def test_sync_skips_bill_on_other_errors(self):
        legiscan = Mock()
        legiscan.get_master_list_raw.return_value = {111: "new", 222: "new"}
        legiscan.get_bill.side_effect = Exception("boom")
        svc, _ = self._service(legiscan)

        assert svc.sync_bills() == 0
        # Two changed bills in each of the two sessions, all attempted
        assert legiscan.get_bill.call_count == 4


class TestFailFastBeforeLegiScan:
    """Database problems must stop the run before any LegiScan query is spent."""

    def test_ingest_incremental_empty_database_raises(self):
        legiscan = Mock()
        repo = Mock()
        repo.get_existing_bills_by_state_number.return_value = {}
        repo.get_last_run_timestamp.return_value = None
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(EmptyDatabaseError):
            svc.ingest_ai_bills(incremental=True)
        legiscan.search_ai_bills.assert_not_called()

    def test_ingest_database_read_error_raises(self):
        legiscan = Mock()
        repo = Mock()
        repo.get_existing_bills_by_state_number.side_effect = DatabaseReadError("401")
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(DatabaseReadError):
            svc.ingest_ai_bills(incremental=True)
        legiscan.search_ai_bills.assert_not_called()

    def test_sync_empty_database_raises(self):
        legiscan = Mock()
        repo = Mock()
        repo.get_distinct_session_ids.return_value = []
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(EmptyDatabaseError):
            svc.sync_bills()
        legiscan.get_master_list_raw.assert_not_called()

    def test_sync_database_read_error_stops_before_master_list(self):
        legiscan = Mock()
        repo = Mock()
        repo.get_distinct_session_ids.return_value = [1, 2]
        repo.get_change_hashes_for_session.side_effect = DatabaseReadError("401")
        svc = IngestionService(legiscan_client=legiscan, bills_repository=repo)

        with pytest.raises(DatabaseReadError):
            svc.sync_bills()
        legiscan.get_master_list_raw.assert_not_called()


class TestBackfillFullText:
    """backfill_full_text must only ever write the full_text column."""

    def _service(self, legiscan, missing_ids):
        repo = Mock()
        repo.get_legiscan_ids_missing_full_text.return_value = missing_ids
        return IngestionService(legiscan_client=legiscan, bills_repository=repo), repo

    def test_backfills_only_bills_missing_full_text(self):
        legiscan = Mock()
        legiscan.get_bill.return_value = {"bill_id": 111, "texts": [{"doc_id": 1}]}
        legiscan.fetch_bill_full_text.return_value = "the bill text"
        svc, repo = self._service(legiscan, [111, 222])

        count = svc.backfill_full_text()

        assert count == 2
        assert repo.update_bill_full_text_by_legiscan_id.call_count == 2
        repo.update_bill_full_text_by_legiscan_id.assert_any_call(111, "the bill text")

    def test_dry_run_does_not_write(self):
        legiscan = Mock()
        legiscan.get_bill.return_value = {"bill_id": 111, "texts": [{"doc_id": 1}]}
        legiscan.fetch_bill_full_text.return_value = "the bill text"
        svc, repo = self._service(legiscan, [111])

        count = svc.backfill_full_text(dry_run=True)

        assert count == 1
        repo.update_bill_full_text_by_legiscan_id.assert_not_called()

    def test_limit_caps_how_many_are_processed(self):
        legiscan = Mock()
        legiscan.get_bill.return_value = {"bill_id": 111, "texts": [{"doc_id": 1}]}
        legiscan.fetch_bill_full_text.return_value = "text"
        svc, _ = self._service(legiscan, [111, 222, 333])

        svc.backfill_full_text(limit=1)

        assert legiscan.get_bill.call_count == 1

    def test_skips_bill_with_no_usable_text(self):
        legiscan = Mock()
        legiscan.get_bill.return_value = {"bill_id": 111, "texts": []}
        legiscan.fetch_bill_full_text.return_value = None
        svc, repo = self._service(legiscan, [111])

        assert svc.backfill_full_text() == 0
        repo.update_bill_full_text_by_legiscan_id.assert_not_called()

    def test_rate_limit_error_propagates(self):
        legiscan = Mock()
        legiscan.get_bill.side_effect = LegiScanRateLimitError("quota exceeded")
        svc, repo = self._service(legiscan, [111, 222])

        with pytest.raises(LegiScanRateLimitError):
            svc.backfill_full_text()
        repo.update_bill_full_text_by_legiscan_id.assert_not_called()

    def test_other_errors_are_skipped(self):
        legiscan = Mock()
        legiscan.get_bill.side_effect = [Exception("boom"), {"bill_id": 222, "texts": [{"doc_id": 1}]}]
        legiscan.fetch_bill_full_text.return_value = "text"
        svc, repo = self._service(legiscan, [111, 222])

        assert svc.backfill_full_text() == 1
        repo.update_bill_full_text_by_legiscan_id.assert_called_once_with(222, "text")

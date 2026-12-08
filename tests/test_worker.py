import hashlib
import hmac
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import httpx
import pytest
import respx
from fastapi.testclient import TestClient
from sqlalchemy import delete
from sqlmodel import Session, col, select

from chronos.sql_models import WebhookEndpoint, WebhookLog, WebhookStatus
from chronos.worker import _delete_old_logs_job, task_delete_endpoint, task_send_webhooks
from tests.test_helpers import (
    _get_webhook_headers,
    create_endpoint_from_dft_data,
    create_webhook_log_from_dft_data,
    get_dft_con_webhook_data,
    get_dft_webhook_data,
    get_failed_response,
    get_successful_response,
)


class TestWorkers:
    @pytest.fixture
    def db(self, engine, create_tables):
        """Plain session on the shared (session-scoped) engine; the real Celery tasks commit here.

        Clean up the rows on teardown rather than dropping the tables — these tests share the
        session engine with the app_db-based files, so dropping the schema mid-session would
        break every later test that relies on it.
        """
        with Session(engine) as session:
            yield session
            session.exec(delete(WebhookLog))
            session.exec(delete(WebhookEndpoint))
            session.commit()

    @pytest.fixture(autouse=True)
    def no_retry_enqueue(self):
        """Prevent task_retry_single_webhook.apply_async from firing real Celery tasks in these tests."""
        with patch('chronos.worker.task_retry_single_webhook.apply_async'):
            yield

    @respx.mock
    def test_send_webhook_one(self, db: Session, client: TestClient, celery_session_worker):
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))

        endpoints = db.exec(select(WebhookEndpoint)).all()
        assert len(endpoints) == 1

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        sending_webhooks = task_send_webhooks.delay(json.dumps(payload))
        sending_webhooks.get(timeout=10)
        assert mock_request.called

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 1

        webhook = webhooks[0]
        assert webhook.status == WebhookStatus.SUCCESS
        assert webhook.status_code == 200

    @respx.mock
    def test_send_webhook_user_agent_is_tutorcruncher(self, db: Session, client: TestClient, celery_session_worker):
        """TC2 deliveries must still send User-Agent: TutorCruncher after the shared user_agent param was added."""
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_webhook_data()
        mock_request = respx.post(ep.webhook_url).mock(
            return_value=get_successful_response(payload, _get_webhook_headers())
        )

        task_send_webhooks(json.dumps(payload))

        assert mock_request.called
        assert mock_request.calls[0].request.headers['user-agent'] == 'TutorCruncher'

    @respx.mock
    def test_send_many_endpoints(self, db: Session, client: TestClient, celery_session_worker):
        endpoints = db.exec(select(WebhookEndpoint)).all()
        assert len(endpoints) == 0

        eps = create_endpoint_from_dft_data(count=10)
        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        for ep in eps:
            mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))
            db.add(ep)
        db.commit()

        endpoints = db.exec(select(WebhookEndpoint)).all()
        assert len(endpoints) == 10

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        sending_webhooks = task_send_webhooks.delay(json.dumps(payload))
        sending_webhooks.get(timeout=10)
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 10
        assert mock_request.called

    @respx.mock
    def test_send_correct_branch(self, db: Session, client: TestClient, celery_session_worker):
        endpoints = db.exec(select(WebhookEndpoint)).all()
        assert len(endpoints) == 0

        for tc_id in range(1, 6):
            ep = create_endpoint_from_dft_data(tc_id=tc_id)[0]
            db.add(ep)

            ep = create_endpoint_from_dft_data(tc_id=tc_id + 10, branch_id=199)[0]
            db.add(ep)

            ep = create_endpoint_from_dft_data(tc_id=tc_id + 100, branch_id=299)[0]
            db.add(ep)
        db.commit()

        endpoints = db.exec(select(WebhookEndpoint)).all()
        assert len(endpoints) == 15

        endpoints_1 = db.exec(select(WebhookEndpoint).where(WebhookEndpoint.org_id == 99)).all()
        assert len(endpoints_1) == 5
        endpoints_2 = db.exec(select(WebhookEndpoint).where(WebhookEndpoint.org_id == 199)).all()
        assert len(endpoints_2) == 5
        endpoints_3 = db.exec(select(WebhookEndpoint).where(WebhookEndpoint.org_id == 299)).all()
        assert len(endpoints_3) == 5

        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        mock_request = respx.post(endpoints[0].webhook_url).mock(return_value=get_successful_response(payload, headers))

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        sending_webhooks = task_send_webhooks.delay(json.dumps(payload))
        sending_webhooks.get(timeout=10)
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 5
        assert len(mock_request.calls) == 5

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_1]))
        ).all()
        assert len(webhooks) == 5

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_2]))
        ).all()
        assert len(webhooks) == 0

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_3]))
        ).all()
        assert len(webhooks) == 0

        payload = get_dft_webhook_data(branch_id=199)
        headers = _get_webhook_headers()
        mock_request.return_value = get_successful_response(payload, headers)

        sending_webhooks = task_send_webhooks.delay(json.dumps(payload))
        sending_webhooks.get(timeout=10)
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 10
        assert len(mock_request.calls) == 10

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_1]))
        ).all()
        assert len(webhooks) == 5

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_2]))
        ).all()
        assert len(webhooks) == 5

        webhooks = db.exec(
            select(WebhookLog).where(col(WebhookLog.webhook_endpoint_id).in_([ep.id for ep in endpoints_3]))
        ).all()
        assert len(webhooks) == 0

    @respx.mock
    def test_send_webhook_fail_to_send_only_one(self, db: Session, client: TestClient, celery_session_worker):
        eps = create_endpoint_from_dft_data()
        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        for ep in eps:
            mock_request = respx.post(ep.webhook_url).mock(return_value=get_failed_response(payload, headers))
            db.add(ep)
        db.commit()

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 1
        assert mock_request.called

        webhook = webhooks[0]
        assert webhook.status == WebhookStatus.UNEXPECTED_RESPONSE
        assert webhook.status_code == 409

    @respx.mock
    def test_webhook_not_send_if_active(self, db: Session, client: TestClient, celery_session_worker):
        eps = create_endpoint_from_dft_data(active=False)
        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        for ep in eps:
            mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))
            db.add(ep)
        db.commit()

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert not mock_request.called
        assert not len(webhooks)

    @respx.mock
    def test_webhook_not_send_if_url_incorrect(self, db: Session, client: TestClient, celery_session_worker):
        eps = create_endpoint_from_dft_data(webhook_url='htp://example.com')
        payload = get_dft_webhook_data()
        headers = _get_webhook_headers()
        for ep in eps:
            mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))
            db.add(ep)
        db.commit()

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0

        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert not mock_request.called
        assert not len(webhooks)

    @patch('chronos.worker.app_logger')
    def test_webhook_not_send_if_not_url(self, mock_logger, db: Session, client: TestClient, celery_session_worker):
        eps = create_endpoint_from_dft_data(webhook_url='')
        payload = get_dft_webhook_data()
        for ep in eps:
            db.add(ep)
        db.commit()

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0
        assert not mock_logger.error.called

        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert mock_logger.error.called
        assert 'Webhook URL does not start with an acceptable url scheme:' in mock_logger.error.call_args[0][0]
        assert not len(webhooks)

    @patch('chronos.worker.app_logger')
    @respx.mock
    def test_webhook_not_send_errors(self, mock_logger, db: Session, client: TestClient, celery_session_worker):
        payload = get_dft_webhook_data()
        eps = create_endpoint_from_dft_data(webhook_url='https://test-http-errors.com')
        for ep in eps:
            db.add(ep)
        db.commit()

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 0
        assert not mock_logger.info.called

        mock_request = respx.post(ep.webhook_url).mock(side_effect=httpx.TimeoutException(message='Timeout error'))
        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert mock_logger.info.call_count == 4
        assert 'Timeout error sending webhook to' in mock_logger.info.call_args_list[1][0][0]
        assert mock_request.call_count == 1
        assert len(webhooks) == 1

        webhook = webhooks[0]
        assert webhook.status == WebhookStatus.NO_RESPONSE
        assert webhook.status_code == 999
        assert webhook.response_body == '{"Message": "No response from endpoint"}'
        assert webhook.response_headers == '{"Message": "No response from endpoint"}'

        mock_request = respx.post(eps[0].webhook_url).mock(side_effect=httpx.RequestError(message='Connection error'))
        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert mock_logger.info.call_count == 8
        assert 'HTTP error sending webhook to' in mock_logger.info.call_args_list[5][0][0]
        assert mock_request.call_count == 2
        assert len(webhooks) == 2

        mock_request = respx.post(eps[0].webhook_url).mock(side_effect=httpx.HTTPError(message='HTTP error'))
        task_send_webhooks(json.dumps(payload))
        webhooks = db.exec(select(WebhookLog)).all()
        assert mock_logger.info.call_count == 12
        assert 'HTTP error sending webhook to' in mock_logger.info.call_args_list[9][0][0]
        assert mock_request.call_count == 3
        assert len(webhooks) == 3

    @respx.mock
    def test_split_events_multiple(self, db: Session, client: TestClient, celery_session_worker):
        """An endpoint with 3 events produces 3 webhook logs (one per event)."""
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_webhook_data()
        payload['events'] = [
            {'branch': 99, 'event': 'test_event_1', 'data': {'test': 'data1'}},
            {'branch': 99, 'event': 'test_event_2', 'data': {'test': 'data2'}},
            {'branch': 99, 'event': 'test_event_3', 'data': {'test': 'data3'}},
        ]
        headers = _get_webhook_headers()
        mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))

        task_send_webhooks(json.dumps(payload))

        assert mock_request.call_count == 3
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 3
        for webhook in webhooks:
            assert webhook.status == WebhookStatus.SUCCESS
            assert webhook.status_code == 200

    @respx.mock
    def test_split_events_single_event_per_request_body(self, db: Session, client: TestClient, celery_session_worker):
        """Each request body contains exactly one event with other payload fields preserved."""
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_webhook_data()
        payload['events'] = [
            {'branch': 99, 'event': 'test_event_1', 'data': {'test': 'data1'}},
            {'branch': 99, 'event': 'test_event_2', 'data': {'test': 'data2'}},
        ]
        headers = _get_webhook_headers()
        respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))

        task_send_webhooks(json.dumps(payload))

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 2

        request_bodies = [json.loads(wh.request_body) for wh in webhooks]
        event_names = sorted([rb['events'][0]['event'] for rb in request_bodies])
        assert event_names == ['test_event_1', 'test_event_2']
        for rb in request_bodies:
            assert len(rb['events']) == 1
            assert rb['request_time'] == 1234567890

    @respx.mock
    def test_split_events_multiple_endpoints(self, db: Session, client: TestClient, celery_session_worker):
        """Multiple endpoints each get a separate request per event."""
        ep1 = create_endpoint_from_dft_data(tc_id=1, webhook_url='https://endpoint-one.com')[0]
        ep2 = create_endpoint_from_dft_data(tc_id=2, webhook_url='https://endpoint-two.com')[0]
        db.add(ep1)
        db.add(ep2)
        db.commit()

        payload = get_dft_webhook_data()
        payload['events'] = [
            {'branch': 99, 'event': 'test_event_1', 'data': {'test': 'data1'}},
            {'branch': 99, 'event': 'test_event_2', 'data': {'test': 'data2'}},
            {'branch': 99, 'event': 'test_event_3', 'data': {'test': 'data3'}},
        ]
        headers = _get_webhook_headers()
        mock_ep1 = respx.post(ep1.webhook_url).mock(return_value=get_successful_response(payload, headers))
        mock_ep2 = respx.post(ep2.webhook_url).mock(return_value=get_successful_response(payload, headers))

        task_send_webhooks(json.dumps(payload))

        assert mock_ep1.call_count == 3
        assert mock_ep2.call_count == 3

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 6

        for ep in [ep1, ep2]:
            ep_logs = db.exec(select(WebhookLog).where(WebhookLog.webhook_endpoint_id == ep.id)).all()
            assert len(ep_logs) == 3
            for log in ep_logs:
                body = json.loads(log.request_body)
                assert len(body['events']) == 1

    @respx.mock
    def test_split_events_signature_per_event(self, db: Session, client: TestClient, celery_session_worker):
        """HMAC signature is computed on each individual split payload, not the original."""
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_webhook_data()
        payload['events'] = [
            {'branch': 99, 'event': 'test_event_1', 'data': {'test': 'data1'}},
            {'branch': 99, 'event': 'test_event_2', 'data': {'test': 'data2'}},
        ]
        headers = _get_webhook_headers()
        mock_request = respx.post(ep.webhook_url).mock(return_value=get_successful_response(payload, headers))

        task_send_webhooks(json.dumps(payload))

        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 2
        assert mock_request.call_count == 2

        for call in mock_request.calls:
            request_content = call.request.content
            actual_sig = call.request.headers['webhook-signature']
            expected_sig = hmac.new(ep.api_key.encode(), request_content, hashlib.sha256).hexdigest()
            assert actual_sig == expected_sig
            body = json.loads(request_content.decode())
            assert len(body['events']) == 1

    @respx.mock
    def test_payload_without_events_sent_once(self, db: Session, client: TestClient, celery_session_worker):
        """Payloads without events are forwarded once per endpoint and retain top-level fields."""
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()

        payload = get_dft_con_webhook_data()
        headers = _get_webhook_headers()
        mock_request = respx.post(f'{ep.webhook_url}/test').mock(return_value=get_successful_response(payload, headers))

        task_send_webhooks(json.dumps(payload), url_extension='test')

        assert mock_request.call_count == 1
        webhooks = db.exec(select(WebhookLog)).all()
        assert len(webhooks) == 1

        request_body = json.loads(webhooks[0].request_body)
        assert 'events' not in request_body
        assert request_body['branch_id'] == payload['branch_id']
        assert request_body['request_time'] == payload['request_time']

    def test_delete_old_logs(self, db: Session, client: TestClient, celery_session_worker):
        eps = create_endpoint_from_dft_data()
        for ep in eps:
            db.add(ep)
        db.commit()

        for i in range(30):
            whl = create_webhook_log_from_dft_data(
                webhook_endpoint_id=ep.id,
                timestamp=datetime.now(UTC).replace(tzinfo=None) - timedelta(days=i),
            )
            db.add(whl)
        db.commit()

        logs = db.exec(select(WebhookLog)).all()
        assert len(logs) == 30

        _delete_old_logs_job()
        logs = db.exec(select(WebhookLog)).all()
        # The log from 15 days ago is seconds older than the check and thus sdoesn't get deleted
        assert len(logs) == 15

    def test_delete_endpoint_task_deletes_logs_in_batches(self, db: Session, client: TestClient, celery_session_worker):
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()
        ep_id = ep.id

        for _ in range(5):
            db.add(
                create_webhook_log_from_dft_data(
                    webhook_endpoint_id=ep_id, timestamp=datetime.now(UTC).replace(tzinfo=None)
                )
            )
        db.commit()

        with patch('chronos.worker.WEBHOOK_LOG_DELETE_BATCH_SIZE', 2):
            task_delete_endpoint(ep_id)

        db.expire_all()
        endpoint = db.get(WebhookEndpoint, ep_id)
        logs = db.exec(select(WebhookLog).where(WebhookLog.webhook_endpoint_id == ep_id)).all()
        assert endpoint is None
        assert not logs

    def test_delete_endpoint_task_is_idempotent(self, db: Session, client: TestClient, celery_session_worker):
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()
        ep_id = ep.id

        for _ in range(2):
            db.add(
                create_webhook_log_from_dft_data(
                    webhook_endpoint_id=ep_id, timestamp=datetime.now(UTC).replace(tzinfo=None)
                )
            )
        db.commit()

        task_delete_endpoint(ep_id)
        task_delete_endpoint(ep_id)
        task_delete_endpoint(999999)

        db.expire_all()
        endpoint = db.get(WebhookEndpoint, ep_id)
        logs = db.exec(select(WebhookLog).where(WebhookLog.webhook_endpoint_id == ep_id)).all()
        assert endpoint is None
        assert not logs

    def test_delete_endpoint_task_handles_endpoint_removed_mid_cleanup(
        self, db: Session, client: TestClient, celery_session_worker
    ):
        ep = create_endpoint_from_dft_data()[0]
        db.add(ep)
        db.commit()
        ep_id = ep.id

        for _ in range(2):
            db.add(
                create_webhook_log_from_dft_data(
                    webhook_endpoint_id=ep_id, timestamp=datetime.now(UTC).replace(tzinfo=None)
                )
            )
        db.commit()

        original_get = Session.get
        get_call_count = 0

        def get_side_effect(session, model, ident, *args, **kwargs):
            nonlocal get_call_count
            if model is WebhookEndpoint and ident == ep_id:
                get_call_count += 1
                if get_call_count == 2:
                    with Session(session.get_bind()) as concurrent_db:
                        endpoint = concurrent_db.get(WebhookEndpoint, ep_id)
                        if endpoint is not None:
                            concurrent_db.delete(endpoint)
                            concurrent_db.commit()
                    return None
            return original_get(session, model, ident, *args, **kwargs)

        with patch.object(Session, 'get', autospec=True, side_effect=get_side_effect):
            task_delete_endpoint(ep_id)

        db.expire_all()
        endpoint = db.get(WebhookEndpoint, ep_id)
        logs = db.exec(select(WebhookLog).where(WebhookLog.webhook_endpoint_id == ep_id)).all()
        assert endpoint is None
        assert not logs

    # Used for testing memory usage. Unnecessary for CI testing
    # @profile and install memory-profiler to use
    # def test_delete_old_logs_many(self, db: Session, client: TestClient, celery_session_worker):
    #     eps = create_endpoint_from_dft_data()
    #     for ep in eps:
    #         db.add(ep)
    #     db.commit()
    #
    #     for i in range(0, 30):
    #         whl = create_webhook_log_from_dft_data(
    #             webhook_endpoint_id=ep.id,
    #             timestamp=datetime.utcnow() - timedelta(days=i),
    #         )
    #         db.add(whl)
    #     db.commit()
    #
    #     for y in range(1000):
    #         for i in range(1000):
    #             whl = create_webhook_log_from_dft_data(
    #                 webhook_endpoint_id=ep.id,
    #                 timestamp=datetime.utcnow() - timedelta(days=20),
    #             )
    #             db.add(whl)
    #         db.commit()
    #
    #     logs = db.exec(select(WebhookLog)).all()
    #     assert len(logs) == 1000030
    #
    #     _delete_old_logs_job()
    #     logs = db.exec(select(WebhookLog)).all()
    #     # The log from 15 days ago is seconds older than the check and thus sdoesn't get deleted
    #     assert len(logs) == 15

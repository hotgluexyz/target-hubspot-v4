"""HGI-11844 QA-only runner. No SDK logic or HTTP responses are replaced."""
import ast
import copy
import json
from importlib.metadata import distribution, version
from urllib.parse import urlsplit

import requests
from hotglue_singer_sdk.sinks import BatchSink

from target_hubspot_v4.batch_client import HubspotBatchSink
from target_hubspot_v4.target import TargetHubspotv4


class QAHubspotTarget(TargetHubspotv4):
    """Exercise automatic, explicit and final drains using real HubSpot writes."""

    def _process_lines(self, file_input):
        HubspotBatchSink.max_size = 2
        self.qa_http = []
        self.qa_states = []
        original_send = requests.Session.send

        def observe(session, request, **kwargs):
            response = original_send(session, request, **kwargs)
            path = urlsplit(request.url).path
            if request.url.startswith('https://api.hubapi.com/crm/'):
                event = {'method': request.method, 'path': path, 'status': response.status_code}
                if request.body and '/batch/' in path:
                    event['batch_size'] = len(json.loads(request.body).get('inputs', []))
                self.qa_http.append(event)
                self.logger.info('SDK_QA_HTTP %s', json.dumps(event))
            return response

        requests.Session.send = observe
        self.logger.info('SDK_QA_VERSION %s', version('hotglue-singer-sdk'))
        self.logger.info('SDK_QA_ORIGIN %s', distribution('hotglue-singer-sdk').read_text('direct_url.json'))
        messages = [json.loads(line) for line in file_input if line.strip()]
        schemas = [m for m in messages if m['type'] == 'SCHEMA']
        records = [m for m in messages if m['type'] == 'RECORD']
        # API-source ETL groups streams. Interleave the same records to exercise
        # batch and per-record sinks together, including the QBWC drain boundary.
        indexed = {m['record']['externalId'].rsplit('-', 1)[1]: m for m in records}
        assert set(indexed) == {'c1', 'c2', 'c3', 'c4', 's1', 's2', 's3'}, indexed.keys()
        # Standard API ETL stringifies list columns. Restore this fixture's list
        # so valueType=list is exercised on a real array, not a string.
        description = indexed['s2']['record']['description']
        if isinstance(description, str):
            indexed['s2']['record']['description'] = ast.literal_eval(description)
        assert isinstance(indexed['s2']['record']['description'], list)
        for message in schemas:
            if message['stream'] == 'companies':
                message['schema']['properties']['description'] = {
                    'type': ['string', 'array', 'null'], 'items': {'type': 'string'}
                }
        self.logger.info('SDK_QA_LIST_INPUT %s', json.dumps(indexed['s2']['record']['description']))

        def ordered_input():
            for message in schemas:
                yield json.dumps(message) + '\n'
            for key in ('c1', 's1', 'c2', 'c3', 's2', 'c4', 's3'):
                if key == 's1':
                    sink = self._sinks_active['contacts']
                    assert sink.current_size == 1
                    self.drain_one(sink)
                    self.logger.info('SDK_QA_EXPLICIT_DRAIN contacts')
                yield json.dumps(indexed[key]) + '\n'

        return super()._process_lines(ordered_input())

    def _write_state_message(self, state):
        if hasattr(self, 'qa_states'):
            self.qa_states.append(copy.deepcopy(state))
        return super()._write_state_message(state)

    def _process_endofpipe(self):
        contacts = self._sinks_active['contacts']
        companies = self._sinks_active['companies']
        assert isinstance(contacts, BatchSink)
        assert not isinstance(companies, BatchSink)
        assert contacts.current_size == 1
        super()._process_endofpipe()
        before = len(self.qa_http)
        final = copy.deepcopy(self.qa_states[-1])
        self.drain_all()
        assert self.qa_states[-1] == final, 'Repeated drain changed state'
        assert len(self.qa_http) == before, 'Repeated drain made extra HTTP requests'
        summary = {'batch_limit': 2, 'batch_sink': 'contacts', 'per_record_sink': 'companies',
                   'extra_final_drain_requests': len(self.qa_http) - before,
                   'extra_final_drain_state_unchanged': True,
                   'http': self.qa_http, 'final_state': final}
        self.logger.info('SDK_QA_RESULT %s', json.dumps(summary))

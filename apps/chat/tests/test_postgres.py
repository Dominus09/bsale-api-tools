"""Optional integration check against a new local server. Never uses a configured URL."""
from contextlib import closing
from importlib.util import find_spec
import tempfile
import unittest
from unittest.mock import Mock, patch

import luna
from db import Database
from gowa import Gowa
from service import COPILOT, Chat, Conflict


@unittest.skipUnless(find_spec('psycopg') and find_spec('pgserver'),
                     'Requires psycopg and pgserver in the test environment')
class PostgresTests(unittest.TestCase):
    def test_reservation_and_draft_are_shared_across_connections(self):
        import pgserver

        root = self.enterContext(tempfile.TemporaryDirectory())
        try:
            server = self.enterContext(pgserver.get_server(root))
        except PermissionError as exc:
            self.skipTest(f'Local server unavailable: {exc}')
        uri = server.get_uri()
        self.assertTrue(uri.startswith(('postgresql://', 'postgres://')))
        connections = [self.enterContext(closing(Database(uri))) for _ in range(2)]
        phone = '56900000001'
        gateway = Mock(spec=Gowa)
        gateway.messages.return_value = [
            dict(id='remote', outgoing=False, body='!prueba ¿Cuándo despachan?', ts=1800000001)
        ]
        clock = self.enterContext(patch('service.now', return_value=1800000000))
        self.enterContext(patch('service.month', return_value='2026-12'))
        first, second = [Chat(db, gateway, 'dummy', {phone: 'Prueba'}) for db in connections]
        first.edit(phone, mode=COPILOT)
        clock.return_value += 1
        first.ingest(phone)
        second.ingest(phone)
        thread = second.snapshot()['contacts'][0]
        self.assertEqual(thread['unread'], 1)
        source = thread['messages'][0]['seq']

        def verify_pending(*_):
            self.assertEqual(second.snapshot()['usage']['held'], luna.RESERVE_USD_MICRO)
            with self.assertRaises(Conflict):
                second.suggest(phone, source)
            return dict(body='Por confirmar.', model=luna.MODEL, input_tokens=280,
                        output_tokens=20, cost_usd_micro=38)

        with patch.object(luna, 'generate', side_effect=verify_pending) as generate:
            self.assertEqual(first.suggest(phone, source), 'Por confirmar.')
            self.assertEqual(second.suggest(phone, source), 'Por confirmar.')
            generate.assert_called_once()
        usage = second.snapshot()['usage']
        self.assertEqual((usage['calls'], usage['spent'], usage['held']), (1, 38, 0))
        gateway.send.assert_not_called()
